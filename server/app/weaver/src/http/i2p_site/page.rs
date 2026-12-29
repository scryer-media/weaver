// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Rewrites a page as it streams, so that what it loads and links is reached
// through Weaver. Its scripts are left as they are.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use encoding_rs::Encoding;
use lol_html::errors::RewritingError;
use lol_html::html_content::{ContentType, TextChunk};
use lol_html::send::{Element, HtmlRewriter, Settings};
use lol_html::{AsciiCompatibleEncoding, HandlerResult, MemorySettings, element, text};
use weaver_server_api::proxies::PageIcon;
use weaver_server_core::persistence::i2p::SiteScripts;

use super::address::{Address, Use};
use super::style::Style;

// The most a page has held at once: a tag, or a run of text cut short.
const MAX_HELD: usize = 4 * 1024 * 1024;

type Written = Arc<Mutex<Vec<u8>>>;

pub(super) struct Page {
    rewriter: HtmlRewriter<'static, Box<dyn FnMut(&[u8]) + Send>>,
    written: Written,
}

impl Page {
    // `charset` is the one the site gave the page, if it gave one. None for
    // one that no page is read in by its bytes. The icon it names is noted in
    // `icon` as it is read.
    pub(super) fn new(
        address: &Address,
        charset: Option<&str>,
        scripts: SiteScripts,
        icon: PageIcon,
    ) -> Option<Self> {
        let encoding = match charset {
            Some(charset) => Encoding::for_label(charset.as_bytes())?,
            None => encoding_rs::UTF_8,
        };
        let mut settings = Settings::new_send()
            .with_encoding(AsciiCompatibleEncoding::new(encoding)?)
            // A page often names its charset itself alone.
            .with_adjust_charset_on_meta_tag(charset.is_none());
        match scripts {
            SiteScripts::On => {}
            SiteScripts::Off => settings = with_noscript(address, settings),
        }
        Some(Self::of(address, settings, icon))
    }

    fn of(address: &Address, settings: Settings<'static, 'static>, icon: PageIcon) -> Self {
        let elements = address.clone();
        let sheets = address.clone();
        let mut style = Style::new();
        let settings = settings
            .with_strict(false)
            .with_memory_settings(MemorySettings::new().with_max_allowed_memory_usage(MAX_HELD))
            .append_element_content_handler(element!("*", move |element: &mut Element<'_, '_>| {
                rewrite(&elements, &icon, element)
            }))
            .append_element_content_handler(text!("style", move |chunk: &mut TextChunk<'_>| {
                let last = chunk.last_in_text_node();
                let mut out = Vec::new();
                style
                    .push(&sheets, chunk.as_str().as_bytes(), last, &mut out)
                    .map_err(|_| RewritingFault)?;
                if last {
                    style = Style::new();
                }
                chunk.replace(&String::from_utf8_lossy(&out), ContentType::Html);
                Ok(())
            }));
        let written = Written::default();
        let sink = Arc::clone(&written);
        Self {
            rewriter: HtmlRewriter::new(
                settings,
                Box::new(move |chunk: &[u8]| {
                    let mut written = sink.lock().unwrap_or_else(PoisonError::into_inner);
                    written.extend_from_slice(chunk);
                }),
            ),
            written,
        }
    }

    pub(super) fn push(&mut self, chunk: &[u8]) -> Result<Vec<u8>, RewritingError> {
        self.rewriter.write(chunk)?;
        Ok(taken(&self.written))
    }

    pub(super) fn end(self) -> Result<Vec<u8>, RewritingError> {
        self.rewriter.end()?;
        Ok(taken(&self.written))
    }
}

// The rewriter reads what is in a `noscript` as text, as a browser that runs
// scripts does. One that runs none reads it as part of the page, so it is
// rewritten as a page too.
fn with_noscript(
    address: &Address,
    settings: Settings<'static, 'static>,
) -> Settings<'static, 'static> {
    let address = address.clone();
    let mut held = String::new();
    settings.append_element_content_handler(text!("noscript", move |chunk: &mut TextChunk<'_>| {
        if chunk.as_str().len() > MAX_HELD.saturating_sub(held.len()) {
            return Err(RewritingFault.into());
        }
        held.push_str(chunk.as_str());
        if chunk.last_in_text_node() {
            let within = noscript(&address, &std::mem::take(&mut held))?;
            chunk.replace(&within.unwrap_or_default(), ContentType::Html);
        } else {
            chunk.remove();
        }
        Ok(())
    }))
}

// What is in a `noscript`, rewritten. None for what does not end by itself, as
// one that leaves a tag, a comment or a script open: a browser would read on
// into the page past it, and not as the rewriter does. What is of another
// markup than a page's is none either, as that is left open too.
fn noscript(address: &Address, within: &str) -> Result<Option<String>, RewritingError> {
    const END: &str = "weaver-end";
    let ended = Arc::new(AtomicBool::new(false));
    let foreign = Arc::new(AtomicBool::new(false));
    let (is_ended, is_foreign) = (Arc::clone(&ended), Arc::clone(&foreign));
    let settings = Settings::new_send()
        .with_adjust_charset_on_meta_tag(false)
        .append_element_content_handler(element!(
            "svg, math",
            move |_: &mut Element<'_, '_>| -> HandlerResult {
                is_foreign.store(true, Ordering::Relaxed);
                Ok(())
            }
        ))
        // The site's own of this name go as well.
        .append_element_content_handler(element!(
            END,
            move |element: &mut Element<'_, '_>| -> HandlerResult {
                is_ended.store(true, Ordering::Relaxed);
                element.remove();
                Ok(())
            }
        ));
    // It may be left out yet, so no icon is taken from it.
    let mut page = Page::of(address, settings, PageIcon::default());
    let mut out = page.push(within.as_bytes())?;
    // Read as a tag only where nothing before it is open.
    ended.store(false, Ordering::Relaxed);
    out.extend(page.push(format!("<{END}>").as_bytes())?);
    if !ended.load(Ordering::Relaxed) || foreign.load(Ordering::Relaxed) {
        return Ok(None);
    }
    out.extend(page.end()?);
    Ok(Some(String::from_utf8_lossy(&out).into_owned()))
}

fn taken(written: &Written) -> Vec<u8> {
    std::mem::take(&mut *written.lock().unwrap_or_else(PoisonError::into_inner))
}

// A style sheet of a page, or what is in a `noscript`, could not be rewritten.
#[derive(Debug)]
struct RewritingFault;

impl std::fmt::Display for RewritingFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a text of the page could not be read")
    }
}

impl std::error::Error for RewritingFault {}

// The attributes that hold one address each, and what an element does with it
// that is neither a link nor a frame.
const ADDRESSES: [(&str, Use); 8] = [
    ("href", Use::Load),
    ("xlink:href", Use::Load),
    ("src", Use::Load),
    ("poster", Use::Load),
    ("background", Use::Load),
    ("data", Use::Load),
    ("action", Use::Go),
    ("formaction", Use::Go),
];

// What a link asks a browser to make ready. Most of it no policy governs.
const HINTS: [&str; 5] = [
    "dns-prefetch",
    "preconnect",
    "prefetch",
    "prerender",
    "modulepreload",
];

// Whether `element`, a link, is a hint of somewhere off the site.
fn hints_off(address: &Address, element: &Element<'_, '_>) -> bool {
    let hint = element.get_attribute("rel").is_some_and(|rel| {
        decoded(&rel)
            .split_ascii_whitespace()
            .any(|kind| HINTS.iter().any(|hint| kind.eq_ignore_ascii_case(hint)))
    });
    hint && element
        .get_attribute("href")
        .is_some_and(|to| address.blocks(&decoded(&to), Use::Load))
}

// What of a link's `rel` names an icon.
const ICONS: [&str; 2] = ["icon", "apple-touch-icon"];

// The icon that `element`, a link, names on the site itself, if it does.
fn named_icon(address: &Address, element: &Element<'_, '_>) -> Option<String> {
    let rel = decoded(&element.get_attribute("rel")?);
    rel.split_ascii_whitespace()
        .any(|kind| ICONS.iter().any(|icon| kind.eq_ignore_ascii_case(icon)))
        .then_some(())?;
    address.own_path(&decoded(&element.get_attribute("href")?))
}

fn rewrite(address: &Address, icon: &PageIcon, element: &mut Element<'_, '_>) -> HandlerResult {
    let tag = element.tag_name();
    if tag == "link"
        && icon.noted().is_none()
        && let Some(named) = named_icon(address, element)
    {
        icon.note(&named);
    }
    if tag == "base" || (tag == "link" && hints_off(address, element)) {
        element.remove();
        return Ok(());
    }
    if tag == "meta" {
        return meta(address, element);
    }
    for (name, usage) in ADDRESSES {
        let Some(given) = element.get_attribute(name) else {
            continue;
        };
        // `data` is an address on this element alone.
        if name == "data" && tag != "object" {
            continue;
        }
        let usage = match (tag.as_str(), name) {
            ("a" | "area", _) => Use::Go,
            ("iframe" | "frame" | "embed", "src") | ("object", "data") => Use::Frame,
            _ => usage,
        };
        if let Some(mapped) = address.map(&decoded(&given), usage) {
            set(element, name, &mapped)?;
        }
    }
    for name in ["srcset", "imagesrcset"] {
        if let Some(given) = element.get_attribute(name) {
            set(element, name, &address.srcset(&decoded(&given)))?;
        }
    }
    if let Some(given) = element.get_attribute("style") {
        set(element, "style", &Style::whole(address, &decoded(&given)))?;
    }
    // A sheet that is rewritten is not the one this is the hash of.
    if tag == "link" {
        element.remove_attribute("integrity");
    }
    element.remove_attribute("ping");
    Ok(())
}

fn meta(address: &Address, element: &mut Element<'_, '_>) -> HandlerResult {
    let Some(kind) = element.get_attribute("http-equiv") else {
        return Ok(());
    };
    let kind = decoded(&kind);
    let kind = kind.trim();
    if kind.eq_ignore_ascii_case("refresh") {
        if let Some(given) = element.get_attribute("content") {
            set(element, "content", &address.refresh(&decoded(&given)))?;
        }
    } else if kind.eq_ignore_ascii_case("content-security-policy") {
        // The site's own, which names addresses it does not have here.
        element.remove();
    }
    Ok(())
}

// Set as a page writes it: the quotes are the rewriter's to escape.
fn set(element: &mut Element<'_, '_>, name: &str, value: &str) -> HandlerResult {
    element.set_attribute(name, &value.replace('&', "&amp;"))?;
    Ok(())
}

// An attribute's value with its character references read: by number, and the
// five names an address or a style is written with. Any other stays, and is
// escaped when it is set.
fn decoded(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    let mut rest = value;
    while let Some((before, after)) = rest.split_once('&') {
        out.push_str(before);
        let read = after
            .split_once(';')
            .and_then(|(name, after)| Some((reference(name)?, after)));
        rest = match read {
            Some((read, after)) => {
                out.push(read);
                after
            }
            None => {
                out.push('&');
                after
            }
        };
    }
    out.push_str(rest);
    out
}

fn reference(name: &str) -> Option<char> {
    match name {
        "amp" => Some('&'),
        "lt" => Some('<'),
        "gt" => Some('>'),
        "quot" => Some('"'),
        "apos" => Some('\''),
        _ => {
            let number = name.strip_prefix('#')?;
            let code = match number.strip_prefix(['x', 'X']) {
                Some(hex) => u32::from_str_radix(hex, 16),
                None => number.parse(),
            };
            char::from_u32(code.ok()?)
        }
    }
}
