//! Hashes of `VARBINARY` values, as in Trino: `md5`, `sha1`, `sha256`,
//! `sha512`, their `hmac_` forms, `xxhash64` and `crc32`.

use std::sync::Arc;

use arneb_common::error::ExecutionError;
use arneb_common::types::DataType;
use arrow::array::{ArrayRef, BinaryBuilder, Int64Array};
use hmac::{Hmac, KeyInit, Mac};
use md5::{Digest, Md5};
use sha1::Sha1;
use sha2::{Sha256, Sha512};

use super::args::{check_arity, out_of_domain};
use super::registry::ScalarFunction;
use super::varbinary::binary;

#[derive(Debug)]
struct Hash {
    name: &'static str,
    form: Form,
}

#[derive(Debug, Clone, Copy)]
enum Form {
    Digest(fn(&[u8]) -> Vec<u8>),
    /// Of the value and a key.
    Keyed(fn(&[u8], &[u8]) -> Vec<u8>),
    Checksum(fn(&[u8]) -> u32),
}

pub(super) fn all_hash_functions() -> Vec<Arc<dyn ScalarFunction>> {
    [
        ("MD5", Form::Digest(|v| Md5::digest(v).to_vec())),
        ("SHA1", Form::Digest(|v| Sha1::digest(v).to_vec())),
        ("SHA256", Form::Digest(|v| Sha256::digest(v).to_vec())),
        ("SHA512", Form::Digest(|v| Sha512::digest(v).to_vec())),
        ("XXHASH64", Form::Digest(xxhash64)),
        ("HMAC_MD5", Form::Keyed(hmac::<Hmac<Md5>>)),
        ("HMAC_SHA1", Form::Keyed(hmac::<Hmac<Sha1>>)),
        ("HMAC_SHA256", Form::Keyed(hmac::<Hmac<Sha256>>)),
        ("HMAC_SHA512", Form::Keyed(hmac::<Hmac<Sha512>>)),
        ("CRC32", Form::Checksum(crc32fast::hash)),
    ]
    .into_iter()
    .map(|(name, form)| Arc::new(Hash { name, form }) as _)
    .collect()
}

fn xxhash64(value: &[u8]) -> Vec<u8> {
    twox_hash::XxHash64::oneshot(0, value)
        .to_be_bytes()
        .to_vec()
}

fn hmac<M: Mac + KeyInit>(value: &[u8], key: &[u8]) -> Vec<u8> {
    let mut mac = <M as KeyInit>::new_from_slice(key).expect("HMAC takes a key of any length");
    mac.update(value);
    mac.finalize().into_bytes().to_vec()
}

impl ScalarFunction for Hash {
    fn name(&self) -> &str {
        self.name
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        Ok(match self.form {
            Form::Digest(_) | Form::Keyed(_) => DataType::Binary,
            Form::Checksum(_) => DataType::Int64,
        })
    }

    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        let arity = match self.form {
            Form::Keyed(_) => 2,
            Form::Digest(_) | Form::Checksum(_) => 1,
        };
        check_arity(self.name, args, arity, arity)?;
        let values = binary(&args[0], self.name)?;
        let mut out = BinaryBuilder::new();
        match self.form {
            Form::Checksum(checksum) => {
                let sums: Int64Array = values
                    .iter()
                    .map(|v| v.map(|v| checksum(v).into()))
                    .collect();
                return Ok(Arc::new(sums));
            }
            Form::Digest(digest) => {
                for value in values.iter() {
                    out.append_option(value.map(digest));
                }
            }
            Form::Keyed(digest) => {
                let keys = binary(&args[1], self.name)?;
                for (value, key) in values.iter().zip(keys.iter()) {
                    if value.is_some() && key.is_some_and(<[u8]>::is_empty) {
                        return Err(out_of_domain(self.name, "the key must not be empty"));
                    }
                    out.append_option(value.zip(key).map(|(value, key)| digest(value, key)));
                }
            }
        }
        Ok(Arc::new(out.finish()))
    }
}
