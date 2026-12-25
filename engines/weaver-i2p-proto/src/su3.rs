// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Verification of the SU3 envelope around a reseed ZIP.

use crate::signature::su3_rsa4096;

/// Cap the entire response, including metadata and signature, while fetching it.
pub const MAX_RESEED_BYTES: usize = 512 * 1024;
const MAX_AGE_SECS: u64 = 30 * 24 * 60 * 60;
const CLOCK_SKEW_SECS: u64 = 60;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    TooLarge,
    InvalidHeader,
    InvalidLength,
    WrongSigner,
    InvalidSignature,
    InvalidTimestamp,
    Expired,
}

/// Verify a type 6 reseed against a name and modulus from the accepted trust list.
/// Run on a verification worker. The returned ZIP still needs bounded unpacking
/// and each router record needs its own signature and freshness checks.
pub fn verify_reseed<'a>(
    file: &'a [u8],
    trusted_signer: &str,
    modulus: &[u8; 512],
    now_unix_secs: u64,
) -> Result<&'a [u8], Error> {
    if file.len() > MAX_RESEED_BYTES {
        return Err(Error::TooLarge);
    }
    let (signed, signature) = file.split_last_chunk::<512>().ok_or(Error::InvalidLength)?;
    let (header, body) = signed
        .split_first_chunk::<40>()
        .ok_or(Error::InvalidLength)?;

    // SU3 v0, RSA-4096/SHA-512, ZIP, reseed. Reserved bytes are covered
    // by the signature and ignored as in Java's SU3File.
    if &header[..6] != b"I2Psu3"
        || header[7] != 0
        || header[8..10] != 6u16.to_be_bytes()
        || header[10..12] != 512u16.to_be_bytes()
        || header[13] < 16
        || header[15] == 0
        || header[25] != 0
        || header[27] != 3
    {
        return Err(Error::InvalidHeader);
    }

    let (version, rest) = body
        .split_at_checked(usize::from(header[13]))
        .ok_or(Error::InvalidLength)?;
    let (signer, zip) = rest
        .split_at_checked(usize::from(header[15]))
        .ok_or(Error::InvalidLength)?;
    // Measure the remainder instead of adding an untrusted u64 to an offset.
    if zip.is_empty() || header[16..24] != (zip.len() as u64).to_be_bytes() {
        return Err(Error::InvalidLength);
    }
    if signer != trusted_signer.as_bytes() {
        return Err(Error::WrongSigner);
    }
    su3_rsa4096(modulus, signed, signature).map_err(|_| Error::InvalidSignature)?;

    // Reseed versions are decimal Unix seconds with NUL padding.
    let text = str::from_utf8(version)
        .map_err(|_| Error::InvalidTimestamp)?
        .trim_end_matches('\0')
        .trim_ascii();
    if !text.bytes().all(|b| b.is_ascii_digit()) {
        return Err(Error::InvalidTimestamp);
    }
    let created = text.parse::<u64>().map_err(|_| Error::InvalidTimestamp)?;
    if created > now_unix_secs.saturating_add(CLOCK_SKEW_SECS) {
        return Err(Error::InvalidTimestamp);
    }
    if now_unix_secs.saturating_sub(created) > MAX_AGE_SECS {
        return Err(Error::Expired);
    }
    Ok(zip)
}

#[cfg(test)]
mod tests {
    use super::*;

    const CREATED: u64 = 1_745_582_702;
    // Synthetic empty ZIP signed with an ephemeral OpenSSL RSA key.
    // pkeyutl -sign with rsa_padding_mode:pkcs1 over the raw SHA-512 digest.
    const MODULUS: &str = concat!(
        "9683ddcef5f0ecc35b53efd8f8204519cba2f791a479896899c269fabf2a5a55",
        "a3dadd758565045af8d78000c2f3ae68f59ee1cf18ec7cb8c276b12af313686a",
        "e03ac03341b69cefb922ce9e36ccd31d7bbbbcb9d3ff18ea116ebcfe3bf18eeb",
        "0d39838611687ca860f511232107c0ef60e1a947ac5456c553ba714a39149be0",
        "e839d9ae599d6e9dd7503d663ebbe591894490e87d2af8c1a06a3de00973555e",
        "4e12f5dd36260eb08a23a01bb61dfee585e885efe9a29cbe4fd36855030ec881",
        "c48c18b993458f665530f61709abb4a2fcd3d4c422d810f9b2c6c6d0f9e8c617",
        "140d366115f8b2d570dd86e5012555cf752324a5948382aba69260d31a64e699",
        "109216575b36bc80a62ba64945cdddb0330c2c39610f28a2ee6b49d5ad0da1cb",
        "10453d2ae6a1e4b2f150678a064af0ce2e0aea948a1a7e2a64c5db121374cd64",
        "4c8690e319dc5bfba021515bb380ad78f32aefa664ca6d6f372a7ac8732f51ed",
        "5bbde591e20c15dbecff0c2404d18dc6365aa7bb3e840fc412ab1c9ff9178213",
        "feeabdd52e04dfbbcd40b565a87fca7b705e1d2526ce04c7f33ae11b8d3aedb9",
        "bcf6a8cd0d9208f33e1ce47b6032d81a58483e82ad6df7cc5d026d574e5d1d32",
        "d76e91a017d2d6602f71412748bc237aa060d9a96f1a3b53ed2e5d12962c0b26",
        "4dc3d2e84e03ac8d1cc2dec650e0d7395ed4908ff96c93c4a7ccbdc6b614946d",
    );
    const SIGNATURE: &str = concat!(
        "07a084aa90ec52910ceda2804de736c0d29a4832936e5e8222cfaa3123a0a1cf",
        "b74d7165d5aba398e63297474b162393218f4102598132c00e617064ccfffa52",
        "b53c60a357dd86f47c0edf86c837d980c1b019df657cd022cbf980241757bacc",
        "e0aa6e35845614114681aa3ab685e2f7ba6e9054815ef27d766a9177b5e69e78",
        "8bf527034d2d2addba2f2620b3c1f3de6f799bc94d9dfbe2ab0c3cecf9c24616",
        "5d1ba03e68dc17d50dc392ab8cea5a469c6e2487081411c55036fc9694119796",
        "02bd37b6347f2012303730647060fced9f6d4c84330ec1a91a6cfaefcbec0430",
        "8742c1c3065552330c12fdf25c096d6748ac33a6952441083f83c1a07d1b3007",
        "a3f109561190ac1f942c8ded64b7e09424acbfe1556a92a5a6869abe9e42a2c1",
        "9c8ff6d040307c83b4af66baf1136092b00a7675839b61cad28bc4ee41771537",
        "1020ce1f12cc212a1a6ee43e5089b3d9dc6e1e478018de28b73672bcff0f20b3",
        "66f0d229933772c5cbad3f99f80c888326175d1dad3d24d9d7b582a1a59d7552",
        "583b8dfe7b52ae37f3ec08fc7ce765d5ab06f6f1b65e6c9312057b4edc5925cf",
        "015c245a12ac160a7047ba3d98e1d137c57e556db37c45ab7e00c80f5ff47c4a",
        "fb75396f0396a47c96d3622e168eb96dde8b1fd63526045e12dc21dab9651a94",
        "58722de29beb0be2021559d6cf18f9bf9077e2dd43bb7b115da55ffdb5b99e2e",
    );

    fn fixture() -> (Vec<u8>, [u8; 512]) {
        let mut file = b"I2Psu3\0\0\0\x06\x02\0\0\x10\0\x07".to_vec();
        file.extend_from_slice(&22u64.to_be_bytes());
        file.extend_from_slice(&[0, 0, 0, 3]);
        file.extend_from_slice(&[0; 12]);
        file.extend_from_slice(b"1745582702\0\0\0\0\0\0fixture");
        file.extend_from_slice(b"PK\x05\x06");
        file.extend_from_slice(&[0; 18]);
        file.extend(hex::decode(SIGNATURE).unwrap());
        (file, hex::decode(MODULUS).unwrap().try_into().unwrap())
    }

    #[test]
    fn authenticated_zip_and_time_bounds() {
        let (file, modulus) = fixture();
        let verify = |now| verify_reseed(&file, "fixture", &modulus, now);
        assert_eq!(verify(CREATED + MAX_AGE_SECS), Ok(&file[63..85]));
        assert_eq!(verify(CREATED + MAX_AGE_SECS + 1), Err(Error::Expired));
        assert_eq!(verify(CREATED - CLOCK_SKEW_SECS), Ok(&file[63..85]));
        assert_eq!(
            verify(CREATED - CLOCK_SKEW_SECS - 1),
            Err(Error::InvalidTimestamp)
        );
    }

    #[test]
    fn signer_and_signature_are_both_required() {
        let (mut file, mut modulus) = fixture();
        assert_eq!(
            verify_reseed(&file, "other", &modulus, CREATED),
            Err(Error::WrongSigner)
        );
        modulus[1] ^= 1;
        assert_eq!(
            verify_reseed(&file, "fixture", &modulus, CREATED),
            Err(Error::InvalidSignature)
        );
        modulus[1] ^= 1;
        // Reserved header, time, ZIP and signature all affect verification.
        for offset in [39, 40, 63, 84, 85, file.len() - 1] {
            file[offset] ^= 1;
            assert_eq!(
                verify_reseed(&file, "fixture", &modulus, CREATED),
                Err(Error::InvalidSignature)
            );
            file[offset] ^= 1;
        }
    }

    #[test]
    fn rejects_other_formats_and_untrusted_lengths_before_verification() {
        let (mut file, modulus) = fixture();
        let verify = |input: &[u8]| verify_reseed(input, "fixture", &modulus, CREATED).unwrap_err();
        for end in 0..file.len() {
            assert_eq!(verify(&file[..end]), Error::InvalidLength);
        }
        for (offset, replacement) in [
            (0, 0),
            (7, 1),
            (9, 5),
            (11, 1),
            (13, 15),
            (15, 0),
            (25, 1),
            (27, 1),
        ] {
            let old = std::mem::replace(&mut file[offset], replacement);
            assert_eq!(verify(&file), Error::InvalidHeader);
            file[offset] = old;
        }
        file[16..24].fill(0xff);
        assert_eq!(verify(&file), Error::InvalidLength);
        file[16..24].copy_from_slice(&22u64.to_be_bytes());
        file.push(0);
        assert_eq!(verify(&file), Error::InvalidLength);
        file.resize(MAX_RESEED_BYTES, 0);
        assert_eq!(verify(&file), Error::InvalidLength);
        file.push(0);
        assert_eq!(verify(&file), Error::TooLarge);
    }
}
