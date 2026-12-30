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
use weaver_server_api::proxies::{I2pColorScheme, PageColors, PageIcon};
use weaver_server_core::persistence::i2p::SiteScripts;

use super::address::{Address, Use};
use super::colors::{Color, Role};
use super::library::Script;
use super::recolor::{self, Recolor};
use super::style::Style;

// The most a page has held at once: a tag, or a run of text cut short.
const MAX_HELD: usize = 4 * 1024 * 1024;

type Written = Arc<Mutex<Vec<u8>>>;
type Sink = Box<dyn FnMut(&[u8]) + Send>;

pub(super) struct Page {
    rewriter: HtmlRewriter<'static, Sink>,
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
        colors: PageColors,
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
            SiteScripts::Off => {
                settings = with_noscript(address, colors, settings);
                // The browser runs the library's scripts, so it would show
                // nothing of a `noscript`: what is in one stands in its place.
                if colors == PageColors::Library {
                    settings = settings.append_element_content_handler(element!(
                        "noscript",
                        |element: &mut Element<'_, '_>| -> HandlerResult {
                            element.remove_and_keep_content();
                            Ok(())
                        }
                    ));
                }
            }
        }
        let opening = opening(address, colors);
        Some(Self::of(address, settings, colors, opening, icon))
    }

    // `opening` is put before all else of the page.
    fn of(
        address: &Address,
        settings: Settings<'static, 'static>,
        colors: PageColors,
        mut opening: Option<String>,
        icon: PageIcon,
    ) -> Self {
        let scheme = colors.rewritten_to();
        let elements = address.clone();
        let sheets = address.clone();
        let mut style = Style::new();
        let mut recolor = scheme.map(Recolor::new);
        let settings = settings
            .with_strict(false)
            .with_memory_settings(MemorySettings::new().with_max_allowed_memory_usage(MAX_HELD))
            .append_element_content_handler(element!("*", move |element: &mut Element<'_, '_>| {
                // Read before the page's own is, as that may remove it.
                open(&mut opening, element);
                rewrite(&elements, &icon, element)?;
                if let Some(scheme) = scheme {
                    attributes(scheme, element)?;
                }
                Ok(())
            }))
            .append_element_content_handler(text!("style", move |chunk: &mut TextChunk<'_>| {
                let last = chunk.last_in_text_node();
                let mut out = Vec::new();
                style
                    .push(&sheets, chunk.as_str().as_bytes(), last, &mut out)
                    .map_err(|_| RewritingFault)?;
                if let Some(recolor) = &mut recolor {
                    let given = std::mem::take(&mut out);
                    recolor.push(&given, &mut out);
                }
                if last {
                    style = Style::new();
                    if let Some(ended) = recolor.take() {
                        ended.end(&mut out);
                        recolor = scheme.map(Recolor::new);
                    }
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
    colors: PageColors,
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
            let within = noscript(&address, colors, &std::mem::take(&mut held))?;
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
fn noscript(
    address: &Address,
    colors: PageColors,
    within: &str,
) -> Result<Option<String>, RewritingError> {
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
    let mut page = Page::of(address, settings, colors, None, PageIcon::default());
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

// What of Weaver's is first in a page of a site: the colours of what the site
// gives none, or the library that makes them. A rule here is weaker than any
// of the site's.
fn opening(address: &Address, colors: PageColors) -> Option<String> {
    match colors {
        PageColors::Sites => None,
        PageColors::Rewritten(I2pColorScheme::Dark) => Some(
            "<style>:root{color-scheme:dark}\
             :where(html){background-color:#181a1b;color:#e8e6e3}\
             :where(a:link){color:#8cb4ff}:where(a:visited){color:#c8a8ff}</style>"
                .to_owned(),
        ),
        PageColors::Rewritten(I2pColorScheme::Light) => Some(
            "<style>:root{color-scheme:light}\
             :where(html){background-color:#ffffff;color:#1a1a1a}\
             :where(a:link){color:#0000ee}:where(a:visited){color:#551a8b}</style>"
                .to_owned(),
        ),
        PageColors::Library => {
            let root = address.root().replace('&', "&amp;").replace('"', "&quot;");
            let [library, start] = Script::ALL.map(Script::path);
            Some(format!(
                "<style>:root{{color-scheme:dark}}</style>\
                 <script src=\"{root}/{library}\"></script>\
                 <script src=\"{root}/{start}\"></script>"
            ))
        }
    }
}

// Put `opening` first in the head, or before the first element of a page that
// has none.
fn open(opening: &mut Option<String>, element: &mut Element<'_, '_>) {
    let tag = element.tag_name();
    if tag == "html" {
        return;
    }
    let Some(opening) = opening.take() else {
        return;
    };
    if tag == "head" {
        element.prepend(&opening, ContentType::Html);
    } else {
        element.before(&opening, ContentType::Html);
    }
}

// Bring the colours that `element` names outside a sheet to `scheme`.
fn attributes(scheme: I2pColorScheme, element: &mut Element<'_, '_>) -> HandlerResult {
    if element.removed() {
        return Ok(());
    }
    if let Some(given) = element.get_attribute("style") {
        let given = decoded(&given);
        let brought = Recolor::attribute(scheme, &given);
        if brought != given {
            set(element, "style", &brought)?;
        }
    }
    if element.namespace_uri() == SVG {
        for name in ["fill", "stroke"] {
            if let Some(given) = element.get_attribute(name)
                && let Some(brought) = recolor::value(&decoded(&given), Role::Ink, scheme)
            {
                set(element, name, &brought)?;
            }
        }
        return Ok(());
    }
    let tag = element.tag_name();
    for (name, role) in [("bgcolor", Role::Surface), ("bordercolor", Role::Line)] {
        plain(scheme, element, name, role)?;
    }
    match tag.as_str() {
        "font" | "basefont" | "hr" => {
            plain(scheme, element, "color", Role::Ink)?;
        }
        "body" => {
            plain(scheme, element, "text", Role::Ink)?;
            // Weaver's own rules for a link are stronger than these, and give
            // way to the same colour as a rule.
            let mut rules = String::new();
            for (name, state) in [("link", "link"), ("vlink", "visited"), ("alink", "active")] {
                if let Some(color) = plain(scheme, element, name, Role::Ink)? {
                    rules.push_str(&format!(":where(a:{state}){{color:{color}}}"));
                }
            }
            if !rules.is_empty() {
                element.prepend(&format!("<style>{rules}</style>"), ContentType::Html);
            }
        }
        _ => {}
    }
    Ok(())
}

const SVG: &str = "http://www.w3.org/2000/svg";

// Bring the colour that the attribute `name` holds to `scheme`, and tell what
// it is then. One not written as a sheet would write it stays, and is none.
fn plain(
    scheme: I2pColorScheme,
    element: &mut Element<'_, '_>,
    name: &str,
    role: Role,
) -> Result<Option<String>, lol_html::errors::AttributeNameError> {
    let Some(given) = element.get_attribute(name) else {
        return Ok(None);
    };
    let given = decoded(&given);
    let given = given.trim_ascii();
    let color = match given.strip_prefix('#') {
        Some(digits) if matches!(digits.len(), 3 | 6) => Color::hex(digits.as_bytes()),
        Some(_) => None,
        None => Color::named(given.as_bytes()),
    };
    let Some(color) = color else {
        return Ok(None);
    };
    let Some(brought) = color.brought(role, scheme) else {
        return Ok(Some(given.to_owned()));
    };
    element.set_attribute(name, &brought)?;
    Ok(Some(brought))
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
pub(super) fn decoded(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    let mut rest = value;
    while let Some((before, after)) = rest.split_once('&') {
        out.push_str(before);
        let read = candidate(after)
            .find(';')
            .and_then(|end| Some((after.get(..end)?, after.get(end + 1..)?)))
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

// What of the text after a `&` may be a reference: up to the next `&`, which
// none holds. A number may have any count of zeros before it, so no length
// tells. As no two of these share a byte, looking through each is linear in the
// whole.
pub(super) fn candidate(after: &str) -> &str {
    after.split('&').next().unwrap_or(after)
}

pub(super) fn reference(name: &str) -> Option<char> {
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
