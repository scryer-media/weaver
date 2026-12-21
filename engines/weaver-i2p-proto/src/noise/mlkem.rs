// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The post-quantum contribution to I2P's hybrid handshakes. AWS-LC
//! supplies the randomness for key generation and encapsulation internally.

use aws_lc_rs::kem;

use super::CryptoError;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MlKem {
    MlKem512,
    MlKem768,
    MlKem1024,
}

impl MlKem {
    fn algorithm(self) -> &'static kem::Algorithm {
        match self {
            Self::MlKem512 => &kem::ML_KEM_512,
            Self::MlKem768 => &kem::ML_KEM_768,
            Self::MlKem1024 => &kem::ML_KEM_1024,
        }
    }

    pub(crate) fn generate(self) -> Result<MlKemKey, CryptoError> {
        Ok(MlKemKey(kem::DecapsulationKey::generate(self.algorithm())?))
    }

    /// The provider checks the exact public key length before importing it.
    pub(crate) fn encapsulate(
        self,
        peer: &[u8],
    ) -> Result<(kem::Ciphertext<'static>, kem::SharedSecret), CryptoError> {
        let public = kem::EncapsulationKey::new(self.algorithm(), peer)?;
        Ok(public.encapsulate()?)
    }
}

/// The private key and shared secrets stay in the provider's own containers.
pub(crate) struct MlKemKey(kem::DecapsulationKey);

impl MlKemKey {
    pub fn public_key(&self) -> Result<kem::EncapsulationKeyBytes<'static>, CryptoError> {
        Ok(self.0.encapsulation_key()?.key_bytes()?)
    }

    /// ML-KEM implicitly rejects an invalid ciphertext of the correct size
    /// by deriving a substitute secret. The handshake must authenticate the
    /// subsequent ciphertext before accepting the peer.
    pub fn decapsulate(&self, ciphertext: &[u8]) -> Result<kem::SharedSecret, CryptoError> {
        Ok(self.0.decapsulate(ciphertext.into())?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    mod nist;

    #[test]
    fn all_parameter_sets_round_trip_and_reject_malformed_lengths() {
        for (suite, public_len, ciphertext_len) in [
            (MlKem::MlKem512, 800, 768),
            (MlKem::MlKem768, 1184, 1088),
            (MlKem::MlKem1024, 1568, 1568),
        ] {
            let key = suite.generate().unwrap();
            let public = key.public_key().unwrap();
            assert_eq!(public.as_ref().len(), public_len);
            let (ciphertext, secret) = suite.encapsulate(public.as_ref()).unwrap();
            assert_eq!(ciphertext.as_ref().len(), ciphertext_len);
            let received = key.decapsulate(ciphertext.as_ref()).unwrap();
            assert_eq!(secret.as_ref().len(), 32);
            assert_eq!(received.as_ref(), secret.as_ref());
            assert!(suite.encapsulate(&public.as_ref()[1..]).is_err());
            assert!(suite.encapsulate(&vec![0; public_len + 1]).is_err());
            assert!(suite.encapsulate(&vec![0xff; public_len]).is_err());
            assert!(key.decapsulate(&ciphertext.as_ref()[1..]).is_err());
            assert!(key.decapsulate(&vec![0; ciphertext_len + 1]).is_err());
        }
    }

    // ML-KEM-512 decapsulation vectors from the AWS-LC self-test
    // (aws-lc-sys 0.48.0, crypto/fipsmodule/self_check/self_check.c,
    // kDecapDK, kDecapCiphertext and kDecapSharedSecret, including Rejection).
    #[test]
    fn receives_known_ciphertext_and_implicit_rejection() {
        let raw = hex::decode(concat!(
            "739b8b1f6a5766310b061904021438bbd61a14f085fde029b53386ec3761aae77828fb19dedc50ddc1c32d3a444a154b",
            "f833a82571315a5655fd3b06651c20f7b0378d782472680cfbb91d07d23110d8b158e3a8f3295d9297646de5814ce82a",
            "e874a6454c61f65b0bed7977ce01c76999ce86756da26a2f5a093c05707316d92ac2b25e72c2160e604c90c339d8d03f",
            "a8454d40c707813305e60a48892c6d48fb1819f8a092186249e5021d838bace819a1c7c72c5b45cf8398c52a4bedd3a5",
            "9ea45e48f76ec3e0786871431372b36fa7b56397cb95e9200a990b71bb4e10ba3e7c08c4a62828b549cce4f5087fd2a4",
            "eb7864fddc5f92a868d5bb70ab51510cb043c145b74eb05f72e5964bc70500b0c893e01ea1ab77c4737f236aa8dd1c61",
            "f2d7ae5c9310242812aa034aaad3bcdf224d42f34709c05f1238b218ec33dd804cb33132f3647cbd48a6f5f54a6866b2",
            "4b5183eb6691d0a0846b346f877987f26b76beb305507b34f2e1cc95cb8185bb5e3560676f302752c3824e90bd84081b",
            "28891fcdda313f063765594e41e0852a65551ff250b3188a2a61bc5f76503b3916f06461ca011fe1d19153e26429b037",
            "3a4539df32474776becbeca608e9706f65ad92422bbb28b6b9c96ca02b613d5c06eee31f9f32223300b222e3955cb05a",
            "1babac602ab31e1874154a83d4bc54dcdc94d6d05adfbc6f46613d858145edeb63f92044551bb9e8bb6307101bef5bc2",
            "685bcb04353c94843ec99428698999f99580336a903eb30808e301a18879b09b8b205968e6247f3a14b900935d808a7c",
            "f8218515f3b8c13b540729aa741b42460b4117e0555619460a5a484c52150f3b1b600095d2259f45567a3e034e1439af",
            "5ed3bc41619352775305292426184913c253d95446fc4533fe1279f55a049bcc70ad5086ad72c740d53d585b4b932042",
            "a2843b695c219fb13ca3c0cf6256ca82e58a98fb79880691271c1ac53038953c0ec6079206c50c5d24cdfe80234391ba",
            "1762197df12ccd01047b743b9cab2dc8abb861190ffc92c6a26b8650f6a00df4404db25424686a3455c64590511a343a",
            "8c734c558b4274b439771213ed5bc628585f750b67d3c04296dc4bda5644ecd584ee870b46a704e5d19fa1376e668809",
            "73ab56a5160d8b99c2b4ba4e177c25b24a9bdf80ba1b48c27c88bd2cabbd988034f35ca792549e4d579b20a507454743",
            "1197a3627b5d7c7573fa930652fa999a128915cc01737a0870a302a15138b38548b59a65d397b6a0fcb66123ad9347c8",
            "9cf5be90a9accf4a616f42369a8399cfc46e9cc6a101fc353ff227c6f262b795a21570497a9bad2d7cbf2e877ade82c8",
            "37ea68bc42438df79ec596318b57981c35968715a759f453835cbc27d7594cb865dd51152172b0a136be2a4a95ed0a80",
            "27e15fca373513e98a2a32c8e22462ffb44643541e8c45835e6781d1998e97a94ef498cf41a08020b09f9cac36ac4228",
            "894558f329610d5288208a9b44f614d826440a87b920e07c5470c101245ad7785b30a4c54cd3a0ec088cf6b27d43104c",
            "63f05675682638fbaf16a8aab8910458b5c1e1db60b3a206b7f27f50440bc22609584538b353700901988b4456dad60c",
            "98fa54c2baabd2bb3879b72fbcd503153a68a5283e1760896e19cfdbbcb43e8645889a2ae11c0f9c74aa38b5a813120a",
            "3ff508f753c828f64665f11ea61c54c2a8b0aab8c3d83534af0938dc98598df015c837c69fb5530d7001f53b429c0abe",
            "42306087e538dc27c8d6348096d7cf19412e3e32b3d253c823381983e088c1e0a19f11510733aa07f61602da8dbd206a",
            "62b6a9e190ad8dd9c191526d26d727fd1595465471d2f055b14174e7021c840a621722ac0b76c3f0e41e249c8aa1069c",
            "5255388dbbc8a9d6bdcb3b8a2c1908f540745451706d08bec0902dbeca2ee9890c2a241dde47c3626616b43c7d39f63f",
            "989c6277c30f70f97bad0989cb64acbeb4a403d2a4b65706338986c9a079b18b7d43f119a514aa59066cdc3911cc3cc4",
            "8bec5645927b2563a65137b50256b0f3da25d5e41092009d0c7bc5398bb7cf153ccb854eafb2144093739b7a7ccd03c8",
            "cba8b2c2892e57f99cbd03234f099752d7b105ec45c1a153bb300db7753b3eb30b765956e837bbaa8c51abd8be54eb64",
            "ab5229611b4b8ceed4d77ae3b39335a4a47a68aa38504250829874d0ecc6dff4986d1ae58cfe537afd2e02b2c44ba088",
            "e7f3dbd21f9d1c02371785746e667263b50d48c4855ae249ab4c80c9b493d22bf959cd6e85fd28c0cd9faeced70fa790",
        )).unwrap();
        let key = MlKemKey(kem::DecapsulationKey::new(&kem::ML_KEM_512, &raw).unwrap());
        for (ciphertext, expected) in [
            (
                concat!(
                    "af4a0068c37344d7e106a9cd39779cf8c767d5b81cb3443440dade14c2c48327ba342845dc8c588bd25d9b55e27f3313",
                    "42e246bdd56d183ac1e0788420573f37e229d4490bf417b3feda4220d776a529d96f7cddfa1ece8481515693548bb76f",
                    "5fb7daa65dfb13bf84dd1ca4e0ef7e49e0d1e8a3918e3ce9a784b37dc2a4d2d2d311f706e505a1d93e552369e510a0d2",
                    "ca347aecf88462e2fde0a6c9feb49506a4fcebdf9877abd18ca81fea64115fb179e335e006905b722a5888f73d70ed77",
                    "26e0722f55240ee2c205d3e2b2c537a52df02bb693f4d721011735ce11b807437616ff213d71c3a732484c5bc3daedea",
                    "f4fbe02fc5e1b9b0cc82f6a6e51c0bca4f6d66fe1982cfdc4804fbc8a767bc442e8534f63af3b0d057bc6c950b5e0a07",
                    "ae9f0385510ae78c11a2a11ebb849c13e177d982db7cd47d55f8086c14e5c1c3e6c8204941bca37916fe2015c2990d00",
                    "bd98641ce615045386812939d0bcb74277fcb71834ed297eda87db1df91497854895f6cd8d94cfcb41edc1be151df914",
                    "73e37eba546e15627a6dbd583d9ba0ed34ee511a0831eba135682975a239f495e309842babeef6f40e7bb4d6cd45095e",
                    "3f91f9b61b86359cdd05d79bb72f5eaa2eb9854e21a0194c468d9fe7e89f3c0e74f570f88b5b5015d4bb4c8bcb9ea643",
                    "edce57ba72114cf586cd6fb8a4ea5b050447e06bb713891e1346cd2276f2b86396e4cf4241276fecceec79e738dcb474",
                    "5e2dcd7d6898862529f24c3879ebee42d8796792db7a7c86d28ab18f26b99b6cfc82f39fe7c0e570736d33a1770be820",
                    "03666e4f69b1186b3d55838a851b87beb6e72201fe3f8a25f4867ec63ee8feab05fff608390fa48d186069809ca642a0",
                    "e7448f3ad0c2d911b33c175c66a2eadfba79e2bc140c03bf9660ec28b41d071c0ffbc73ce2585f3de5e198f025e7afd4",
                    "bd1267e1f54e063496fef3e966c5b71a565bf9bcfc7034216b5bf621a2c2179b52e9c992871bd66187396dc69f2394ab",
                    "20c417002c830e705a08ac205c613804af15ac2c65553b69d5d012cd90e50a40fddb8edaa83313b0089b5d6997193f21",
                ),
                "be41c07ad05967abf700b8b2e6975e3c1e87503ca0b583e1d73046230e265e5a",
            ),
            (
                concat!(
                    "181af9b9f163a3049d97d8194b5c26355fc9f9dcbf120576abe44d71a0d99106d5575db4d11189c0ebbd3b309e2b7fb8",
                    "6bb251febd0cb51b34728952de93adf152b9b239277904939374cd6389c99ed26dc9b7d7a48282e91c8f5175cad4cb0c",
                    "49fb5b1d5b32fa8904d48449e10a18a3996025b14ec7137c1049e86fa0d125b2b5e1a6d1e8fa8d6dc1db67253cba44b2",
                    "a6b5f1a5e87f05291a03dbd27570702cb70c46e3e2d260984065c9691884d8866232688b7743f27f4692c93e94e10567",
                    "f6226cefe82030fd0a83547a8c0a1ff7ca812608760568ec6928e0e630d7e937a96699147e34be04bbb7ebb55507eb51",
                    "61d0e9db13be2215b721e54741c753e50a50b69c15970cb12c92c405a508aea3ce17b3a84e253614fa678b06f30e197c",
                    "ff1f412438e8004670d888de0df2c1139cc293ee3ab92fa98edd4abe6be6ca7dcd72e72730ad9cafc093594d5742ddf5",
                    "154b63173429dc5ef03399c9d1395108c894b24359d0b1ff449fb8deb0cb5845c71475c5c9a24c7b775e07992149e4e5",
                    "7c7917c01aed402978a0f0a7b590cacfbf21a6cf590a7d0d0ad7a455982be32f94ecb5429c24162e130d9213048a6563",
                    "390f63fe8ffb1aaf2d51dfee477606a385f9a16a0098067ff789102aacd599ee9879ef4db7ebc0f1cc1e7de5d25b6765",
                    "15994a009691f4e2af311ff73d2beacbdb2b2872d27ee02f7050e81198f47fe75e0aa04281f09e5d5d198b08bec56132",
                    "8ecb8d94324ea6e1ad9fad7a8fbf4f4b1b91cc150b0f6c8640af2e112b6eebbe8ea0338120093f58bbe8aeae7df7288f",
                    "ef1de8ab325a92b42c0aa8ed3a62ed9a86e946ffdddc87af8015b4ee64df5ff48e9411545a0078cf16d149fbf31938ae",
                    "b11092727a452ca84babb7038939a8db3fa1044817ec03832f6c0a76e2b616bb40b2e76211b91ff969dce0ad069fb729",
                    "471e95bace358e1bbff2bdabd7429857dbab72214547af1abcdb08896ee77f13f2d75b1717446fca7df32efe1c2d09dc",
                    "fd5bfaffd19ede7e502b6364abe32e844999b4477c998a9fb3c9babbe83c6ec613740c2b0475ecb732de51643868ebb7",
                ),
                "98ed600ffd9e019f350e0a15d4695ba096ce2b32c375244f79a574da06b4b1bd",
            ),
        ] {
            let received = key.decapsulate(&hex::decode(ciphertext).unwrap()).unwrap();
            assert_eq!(hex::encode(received.as_ref()), expected);
        }
    }
}
