// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use crate::errors::ParquetError;
use crate::errors::Result;
use crate::file::metadata::HeapSize;
use aes_gcm::aes::{Aes128, Aes192, Aes256};
use aes_gcm::{AeadInPlace, AesGcm, KeyInit, aead::consts::U12};
use ctr::cipher::{InnerIvInit, StreamCipherCore};
use ctr::{CtrCore, flavors::Ctr32BE};
use ring::aead::{AES_128_GCM, AES_256_GCM, Aad, LessSafeKey, UnboundKey};
use ring::rand::{SecureRandom, SystemRandom};
use std::fmt::{self, Debug};

const RIGHT_TWELVE: u128 = 0x0000_0000_ffff_ffff_ffff_ffff_ffff_ffff;
pub(crate) const NONCE_LEN: usize = 12;
pub(crate) const TAG_LEN: usize = 16;
pub(crate) const SIZE_LEN: usize = 4;

pub(crate) trait BlockDecryptor: Debug + Send + Sync + HeapSize {
    fn decrypt(&self, length_and_ciphertext: &[u8], aad: &[u8]) -> Result<Vec<u8>>;
}

#[expect(
    clippy::large_enum_variant,
    reason = "GcmKey is already behind an Arc or boxed encryptor; keep the common ring key in that allocation"
)]
pub(crate) enum GcmKey {
    Ring(LessSafeKey),
    Aes192(Box<AesGcm<Aes192, U12>>),
}

impl Debug for GcmKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("GcmKey")
    }
}

impl GcmKey {
    pub(crate) fn new(key: &[u8]) -> Result<Self> {
        let algorithm = match key.len() {
            16 => &AES_128_GCM,
            24 => {
                return Ok(Self::Aes192(Box::new(
                    AesGcm::new_from_slice(key).map_err(|_| general_err!("Invalid AES-192 key"))?,
                )));
            }
            32 => &AES_256_GCM,
            len => return Err(general_err!("Unsupported AES key length: {len}")),
        };
        Ok(Self::Ring(LessSafeKey::new(UnboundKey::new(
            algorithm, key,
        )?)))
    }

    fn seal(&self, nonce: &[u8; NONCE_LEN], aad: &[u8], data: &mut [u8]) -> Result<[u8; TAG_LEN]> {
        match self {
            Self::Ring(key) => {
                let nonce = ring::aead::Nonce::assume_unique_for_key(*nonce);
                let tag = key.seal_in_place_separate_tag(nonce, Aad::from(aad), data)?;
                Ok(tag.as_ref().try_into().unwrap())
            }
            Self::Aes192(key) => Ok(key
                .encrypt_in_place_detached(nonce.into(), aad, data)
                .map_err(|_| general_err!("AES-GCM encryption failed"))?
                .into()),
        }
    }

    pub(crate) fn compute_plaintext_tag(
        &self,
        aad: &[u8],
        signed_footer: &[u8],
    ) -> Result<[u8; TAG_LEN]> {
        let (data, signature) = signed_footer
            .split_last_chunk::<{ NONCE_LEN + TAG_LEN }>()
            .ok_or_else(|| general_err!("Truncated footer signature"))?;
        self.seal(
            signature[..NONCE_LEN].try_into().unwrap(),
            aad,
            &mut data.to_vec(),
        )
    }
}

impl HeapSize for GcmKey {
    fn heap_size(&self) -> usize {
        match self {
            Self::Ring(_) => 0,
            Self::Aes192(key) => std::mem::size_of_val(key.as_ref()),
        }
    }
}

impl BlockDecryptor for GcmKey {
    fn decrypt(&self, buffer: &[u8], aad: &[u8]) -> Result<Vec<u8>> {
        let (nonce, ciphertext) = split_module(buffer)?;
        let mut data = ciphertext.to_vec();
        let end = data
            .len()
            .checked_sub(TAG_LEN)
            .ok_or_else(|| general_err!("Truncated GCM tag"))?;
        match self {
            Self::Ring(key) => {
                key.open_in_place(
                    ring::aead::Nonce::assume_unique_for_key(*nonce),
                    Aad::from(aad),
                    &mut data,
                )?;
            }
            Self::Aes192(key) => {
                let (data, tag) = data.split_at_mut(end);
                key.decrypt_in_place_detached(
                    nonce.into(),
                    aad,
                    data,
                    aes_gcm::Tag::from_slice(tag),
                )
                .map_err(|_| general_err!("AES-GCM authentication failed"))?;
            }
        }
        data.truncate(end);
        Ok(data)
    }
}

fn split_module(buffer: &[u8]) -> Result<(&[u8; NONCE_LEN], &[u8])> {
    let (header, ciphertext) = buffer
        .split_at_checked(SIZE_LEN + NONCE_LEN)
        .ok_or_else(|| general_err!("Truncated encrypted module"))?;
    Ok((header[SIZE_LEN..].try_into().unwrap(), ciphertext))
}

fn module_buffer(plaintext: &[u8], nonce: &[u8; NONCE_LEN], tag_len: usize) -> Result<Vec<u8>> {
    let length = plaintext
        .len()
        .checked_add(NONCE_LEN + tag_len)
        .and_then(|len| u32::try_from(len).ok())
        .ok_or_else(|| general_err!("Plaintext data too long"))?;
    let mut buffer = Vec::with_capacity(
        (length as usize)
            .checked_add(SIZE_LEN)
            .ok_or_else(|| general_err!("Encrypted module too long"))?,
    );
    buffer.extend_from_slice(&length.to_le_bytes());
    buffer.extend_from_slice(nonce);
    buffer.extend_from_slice(plaintext);
    Ok(buffer)
}

pub(crate) trait BlockEncryptor: Debug + Send + Sync {
    fn encrypt(&mut self, plaintext: &[u8], aad: &[u8]) -> Result<Vec<u8>>;
}

#[derive(Debug)]
struct CounterNonce {
    start: u128,
    counter: u128,
}

impl CounterNonce {
    pub fn new(rng: &SystemRandom) -> Result<Self> {
        let mut buf = [0; 16];
        rng.fill(&mut buf)?;

        // Since this is a random seed value, endianness doesn't matter at all,
        // and we can use whatever is platform-native.
        let start = u128::from_ne_bytes(buf) & RIGHT_TWELVE;
        let counter = start.wrapping_add(1);

        Ok(Self { start, counter })
    }

    /// One accessor for the nonce bytes to avoid potentially flipping endianness
    #[inline]
    pub fn get_bytes(&self) -> [u8; NONCE_LEN] {
        self.counter.to_le_bytes()[0..NONCE_LEN].try_into().unwrap()
    }

    fn advance(&mut self) -> Result<[u8; NONCE_LEN]> {
        // If we've wrapped around, we've exhausted this nonce sequence
        if (self.counter & RIGHT_TWELVE) == (self.start & RIGHT_TWELVE) {
            Err(general_err!("Nonce sequence exhausted"))
        } else {
            // Otherwise, just advance and return the new value
            let buf = self.get_bytes();
            self.counter = self.counter.wrapping_add(1);
            Ok(buf)
        }
    }
}

#[derive(Debug)]
pub(crate) struct GcmBlockEncryptor {
    key: GcmKey,
    nonce_sequence: CounterNonce,
}

impl GcmBlockEncryptor {
    pub(crate) fn new(key: &[u8]) -> Result<Self> {
        Ok(Self {
            key: GcmKey::new(key)?,
            nonce_sequence: CounterNonce::new(&SystemRandom::new())?,
        })
    }
}

impl BlockEncryptor for GcmBlockEncryptor {
    fn encrypt(&mut self, plaintext: &[u8], aad: &[u8]) -> Result<Vec<u8>> {
        let nonce = self.nonce_sequence.advance()?;
        let mut buffer = module_buffer(plaintext, &nonce, TAG_LEN)?;
        let tag = self
            .key
            .seal(&nonce, aad, &mut buffer[SIZE_LEN + NONCE_LEN..])?;
        buffer.extend_from_slice(&tag);
        Ok(buffer)
    }
}

#[derive(Debug)]
pub(crate) enum CtrKey {
    Aes128(Aes128),
    Aes192(Aes192),
    Aes256(Aes256),
}

impl CtrKey {
    pub(crate) fn new(key: &[u8]) -> Result<Self> {
        match key.len() {
            16 => Ok(Self::Aes128(Aes128::new_from_slice(key).unwrap())),
            24 => Ok(Self::Aes192(Aes192::new_from_slice(key).unwrap())),
            32 => Ok(Self::Aes256(Aes256::new_from_slice(key).unwrap())),
            len => Err(general_err!("Unsupported AES key length: {len}")),
        }
    }

    fn apply(&self, nonce: &[u8; NONCE_LEN], data: &mut [u8]) {
        // Parquet stores only the nonce. The low 32 bits of the IV start at one.
        let mut iv = [0; 16];
        iv[..NONCE_LEN].copy_from_slice(nonce);
        iv[15] = 1;
        let iv = iv.into();
        match self {
            Self::Aes128(key) => {
                CtrCore::<_, Ctr32BE>::inner_iv_init(key, &iv).apply_keystream_partial(data.into())
            }
            Self::Aes192(key) => {
                CtrCore::<_, Ctr32BE>::inner_iv_init(key, &iv).apply_keystream_partial(data.into())
            }
            Self::Aes256(key) => {
                CtrCore::<_, Ctr32BE>::inner_iv_init(key, &iv).apply_keystream_partial(data.into())
            }
        }
    }
}

impl HeapSize for CtrKey {
    fn heap_size(&self) -> usize {
        0
    }
}

impl BlockDecryptor for CtrKey {
    fn decrypt(&self, buffer: &[u8], _aad: &[u8]) -> Result<Vec<u8>> {
        let (nonce, ciphertext) = split_module(buffer)?;
        let mut data = ciphertext.to_vec();
        self.apply(nonce, &mut data);
        Ok(data)
    }
}

#[derive(Debug)]
pub(crate) struct CtrBlockEncryptor {
    key: CtrKey,
    nonce_sequence: CounterNonce,
}

impl CtrBlockEncryptor {
    pub(crate) fn new(key: &[u8]) -> Result<Self> {
        Ok(Self {
            key: CtrKey::new(key)?,
            nonce_sequence: CounterNonce::new(&SystemRandom::new())?,
        })
    }
}

impl BlockEncryptor for CtrBlockEncryptor {
    fn encrypt(&mut self, plaintext: &[u8], _aad: &[u8]) -> Result<Vec<u8>> {
        let nonce = self.nonce_sequence.advance()?;
        let mut buffer = module_buffer(plaintext, &nonce, 0)?;
        self.key.apply(&nonce, &mut buffer[SIZE_LEN + NONCE_LEN..]);
        Ok(buffer)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decode_hex(hex: &str) -> Vec<u8> {
        let (chunks, remainder) = hex.as_bytes().as_chunks::<2>();
        assert!(remainder.is_empty());
        chunks
            .iter()
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            .collect()
    }

    #[test]
    fn test_round_trip() {
        for key_len in [16, 24, 32] {
            let key = vec![0; key_len];
            let wrong_key = vec![1; key_len];
            let mut encryptor = GcmBlockEncryptor::new(&key).unwrap();
            let decryptor = GcmKey::new(&key).unwrap();
            let wrong_decryptor = GcmKey::new(&wrong_key).unwrap();

            let ciphertext = encryptor.encrypt(b"hello, world!", b"some aad").unwrap();
            assert_eq!(
                decryptor.decrypt(&ciphertext, b"some aad").unwrap(),
                b"hello, world!"
            );
            assert!(decryptor.decrypt(&ciphertext, b"wrong aad").is_err());
            assert!(wrong_decryptor.decrypt(&ciphertext, b"some aad").is_err());

            let mut tampered = ciphertext.clone();
            *tampered.last_mut().unwrap() ^= 1;
            assert!(decryptor.decrypt(&tampered, b"some aad").is_err());
        }
    }

    #[test]
    fn test_aes192_gcm_nist_kat() {
        // NIST SP 800-38D Test Case 9 (AES-192-GCM, 96-bit IV, 60-byte PT, 20-byte AAD)
        let key = decode_hex("feffe9928665731c6d6a8f9467308308feffe9928665731c");
        let nonce: [u8; NONCE_LEN] = decode_hex("cafebabefacedbaddecaf888").try_into().unwrap();
        let aad = decode_hex("feedfacedeadbeeffeedfacedeadbeefabaddad2");
        let plaintext = decode_hex(
            "d9313225f88406e5a55909c5aff5269a86a7a9531534f7da2e4c303d8a318a72\
             1c3c0c95956809532fcf0e2449a6b525b16aedf5aa0de657ba637b39",
        );
        let expected_ciphertext = decode_hex(
            "3980ca0b3c00e841eb06fac4872a2757859e1ceaa6efd984628593b40ca1e19c\
             7d773d00c144c525ac619d18c84a3f4718e2448b2fe324d9ccda2710",
        );
        let expected_tag: [u8; TAG_LEN] = decode_hex("2519498e80f1478f37ba55bd6d27618c")
            .try_into()
            .unwrap();

        let gcm = GcmKey::new(&key).unwrap();
        let mut buf = plaintext.clone();
        let tag = gcm.seal(&nonce, &aad, &mut buf).unwrap();
        assert_eq!(buf, expected_ciphertext);
        assert_eq!(tag, expected_tag);

        let mut module = module_buffer(&expected_ciphertext, &nonce, TAG_LEN).unwrap();
        module.extend_from_slice(&expected_tag);
        assert_eq!(gcm.decrypt(&module, &aad).unwrap(), plaintext);
    }

    #[test]
    fn test_ctr_round_trip() {
        for key_len in [16, 24, 32] {
            let key = vec![key_len as u8; key_len];
            let mut encryptor = CtrBlockEncryptor::new(&key).unwrap();
            let decryptor = CtrKey::new(&key).unwrap();
            let mut prev_nonce = None;

            for len in [0, 1, 15, 16, 17, 65] {
                let plaintext: Vec<u8> = (0..len).map(|i| i as u8).collect();
                let module = encryptor.encrypt(&plaintext, &[]).unwrap();
                assert_eq!(module.len(), SIZE_LEN + NONCE_LEN + len);
                let encoded_len = u32::from_le_bytes(module[..SIZE_LEN].try_into().unwrap());
                assert_eq!(encoded_len as usize, NONCE_LEN + len);

                let nonce = &module[SIZE_LEN..SIZE_LEN + NONCE_LEN];
                if let Some(prev) = prev_nonce {
                    assert_ne!(nonce, prev);
                }
                prev_nonce = Some(nonce.to_vec());

                assert_eq!(decryptor.decrypt(&module, &[]).unwrap(), plaintext);
            }

            assert!(decryptor.decrypt(&[0; SIZE_LEN], &[]).is_err());
        }
    }

    #[test]
    fn test_ctr_kat() {
        // Reference vectors verified with OpenSSL `enc -aes-{128,192,256}-ctr`
        // using Parquet IV = 12-byte nonce || 0x00000001 on 37 bytes (2 blocks + 5 tail bytes).
        let nonce: [u8; NONCE_LEN] = decode_hex("a0a1a2a3a4a5a6a7a8a9aaab").try_into().unwrap();
        let plaintext: Vec<u8> = (0..37u8).collect();

        let cases = [
            (
                "000102030405060708090a0b0c0d0e0f",
                "fcef6b1e26c27fb4a9afd2a97b5d7e6aba972aa86a9c251d9261af1b5a0fae7f73cf012ba7",
            ),
            (
                "000102030405060708090a0b0c0d0e0f1011121314151617",
                "85f56a005b580bca1cb5eab4e555d1f62b73ac71ed460e64e62ca5daf3c0ea66b4360931b9",
            ),
            (
                "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
                "5c689426ab4e95a7f02b00216d14cbdff6096e3e51de14a87a7c9dc81b67dec1508d7b33b6",
            ),
        ];

        for (key_hex, expected_ct_hex) in cases {
            let key = CtrKey::new(&decode_hex(key_hex)).unwrap();
            let expected_ct = decode_hex(expected_ct_hex);
            let mut module = module_buffer(&expected_ct, &nonce, 0).unwrap();
            assert_eq!(key.decrypt(&module, &[]).unwrap(), plaintext);

            let mut encrypted = plaintext.clone();
            key.apply(&nonce, &mut encrypted);
            assert_eq!(encrypted, expected_ct);

            // Re-decrypting the freshly encrypted module yields original plaintext
            module[SIZE_LEN + NONCE_LEN..].copy_from_slice(&encrypted);
            assert_eq!(key.decrypt(&module, &[]).unwrap(), plaintext);
        }
    }
}
