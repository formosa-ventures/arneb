//! TLS settings shared by the connectors that open their own connections:
//! libpq's `sslmode` levels and the certificates they verify against.

use std::fmt;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::client::WebPkiServerVerifier;
use rustls::crypto::{verify_tls12_signature, verify_tls13_signature, CryptoProvider};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{
    CertificateError, ClientConfig, DigitallySignedStruct, Error as TlsError, RootCertStore,
    SignatureScheme,
};

/// How a connection to a remote database is encrypted and what of the
/// server's certificate is checked; the names and meanings of libpq's
/// `sslmode`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum SslMode {
    /// Never encrypt.
    Disable,
    /// Encrypt if the server can, without checking its certificate; connect
    /// unencrypted otherwise.
    #[default]
    Prefer,
    /// Encrypt or fail, without checking the certificate.
    Require,
    /// Encrypt or fail; the certificate must come from a trusted CA.
    VerifyCa,
    /// Encrypt or fail; the certificate must come from a trusted CA and
    /// name the host connected to.
    VerifyFull,
}

impl SslMode {
    /// The mode as written in the configuration.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Disable => "disable",
            Self::Prefer => "prefer",
            Self::Require => "require",
            Self::VerifyCa => "verify-ca",
            Self::VerifyFull => "verify-full",
        }
    }

    /// Whether the mode checks who issued the server's certificate.
    pub fn verifies(self) -> bool {
        matches!(self, Self::VerifyCa | Self::VerifyFull)
    }
}

impl fmt::Display for SslMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for SslMode {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, String> {
        [
            Self::Disable,
            Self::Prefer,
            Self::Require,
            Self::VerifyCa,
            Self::VerifyFull,
        ]
        .into_iter()
        .find(|mode| mode.as_str() == s)
        .ok_or_else(|| {
            "ssl_mode must be disable, prefer, require, verify-ca or verify-full".to_string()
        })
    }
}

/// Refuses an `ssl_root_cert` that `mode` would not use, so that a catalog
/// which names a CA is never connected to without checking it.
pub fn check_root_cert(mode: SslMode, root_cert: Option<&Path>) -> Result<(), String> {
    if root_cert.is_some() && !mode.verifies() {
        return Err(format!(
            "ssl_root_cert needs ssl_mode verify-ca or verify-full (ssl_mode is {mode})"
        ));
    }
    Ok(())
}

/// The CA certificates a verifying mode trusts: those in the PEM file
/// `root_cert`, or the system's trust store without one.
pub fn load_roots(root_cert: Option<&Path>) -> Result<Vec<CertificateDer<'static>>, String> {
    let Some(path) = root_cert else {
        let mut certs = rustls_native_certs::load_native_certs().certs;
        // A system store may hold certificates rustls cannot use.
        certs.retain(|cert| RootCertStore::empty().add(cert.clone()).is_ok());
        if certs.is_empty() {
            return Err(
                "the system trust store has no CA certificates; set ssl_root_cert".to_string(),
            );
        }
        return Ok(certs);
    };
    let fail = |e: String| format!("ssl_root_cert {}: {e}", path.display());
    let certs = CertificateDer::pem_file_iter(path)
        .and_then(Iterator::collect::<Result<Vec<_>, _>>)
        .map_err(|e| fail(e.to_string()))?;
    if certs.is_empty() {
        return Err(fail("no PEM certificate in the file".into()));
    }
    Ok(certs)
}

/// The rustls provider Arneb uses.
fn provider() -> Arc<CryptoProvider> {
    Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}

/// Makes that provider the process default if none is set, for a driver that
/// builds its rustls configuration without naming one. Without a default,
/// such a driver panics in a build that has more than one provider.
pub fn install_default_provider() {
    if CryptoProvider::get_default().is_none() {
        // An error means another thread installed one first.
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    }
}

/// The rustls client configuration for `mode`, trusting `root_cert` (see
/// [`load_roots`]) if the mode verifies. For [`SslMode::Disable`] it is never
/// used.
pub fn client_config(mode: SslMode, root_cert: Option<PathBuf>) -> Result<ClientConfig, String> {
    let provider = provider();
    let ca = if mode.verifies() {
        let mut roots = RootCertStore::empty();
        for cert in load_roots(root_cert.as_deref())? {
            roots
                .add(cert)
                .map_err(|e| format!("unusable CA certificate: {e}"))?;
        }
        Some(
            WebPkiServerVerifier::builder_with_provider(Arc::new(roots), provider.clone())
                .build()
                .map_err(|e| e.to_string())?,
        )
    } else {
        None
    };
    let verifier = Verifier {
        ca,
        check_name: mode == SslMode::VerifyFull,
        provider: provider.clone(),
    };
    Ok(ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| e.to_string())?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(verifier))
        .with_no_client_auth())
}

/// Checks the server's certificate as far as the [`SslMode`] asks. The
/// handshake signature is checked in every mode.
#[derive(Debug)]
struct Verifier {
    /// Checks issuer, validity period and name; `None` accepts any
    /// certificate.
    ca: Option<Arc<WebPkiServerVerifier>>,
    /// Whether a certificate for another host is an error.
    check_name: bool,
    provider: Arc<CryptoProvider>,
}

impl ServerCertVerifier for Verifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, TlsError> {
        let Some(ca) = &self.ca else {
            return Ok(ServerCertVerified::assertion());
        };
        match ca.verify_server_cert(end_entity, intermediates, server_name, ocsp_response, now) {
            // The name is checked last, once the issuer and the validity
            // period have passed.
            Err(TlsError::InvalidCertificate(
                CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. },
            )) if !self.check_name => Ok(ServerCertVerified::assertion()),
            other => other,
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

#[cfg(test)]
mod tests {
    use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};

    use super::*;

    /// A CA and a certificate it issued for `db.internal`.
    fn issue() -> (rcgen::Certificate, CertificateDer<'static>) {
        let ca_key = KeyPair::generate().unwrap();
        let mut ca = CertificateParams::new(Vec::<String>::new()).unwrap();
        ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca_cert = ca.self_signed(&ca_key).unwrap();
        let issuer = Issuer::new(ca, ca_key);
        let leaf = CertificateParams::new(vec!["db.internal".to_string()])
            .unwrap()
            .signed_by(&KeyPair::generate().unwrap(), &issuer)
            .unwrap();
        (ca_cert, leaf.der().clone())
    }

    fn verifier(mode: SslMode, ca: &rcgen::Certificate) -> Verifier {
        let mut roots = RootCertStore::empty();
        roots.add(ca.der().clone()).unwrap();
        Verifier {
            ca: mode.verifies().then(|| {
                WebPkiServerVerifier::builder_with_provider(Arc::new(roots), provider())
                    .build()
                    .unwrap()
            }),
            check_name: mode == SslMode::VerifyFull,
            provider: provider(),
        }
    }

    #[test]
    fn each_mode_checks_what_it_names() {
        let (ca, leaf) = issue();
        let (other_ca, _) = issue();
        let accepts = |mode, ca: &rcgen::Certificate, host: &str| {
            verifier(mode, ca)
                .verify_server_cert(
                    &leaf,
                    &[],
                    &ServerName::try_from(host.to_string()).unwrap(),
                    &[],
                    UnixTime::now(),
                )
                .is_ok()
        };
        // mode, right CA and host, right CA only, neither
        for (mode, expected) in [
            (SslMode::Prefer, [true, true, true]),
            (SslMode::Require, [true, true, true]),
            (SslMode::VerifyCa, [true, true, false]),
            (SslMode::VerifyFull, [true, false, false]),
        ] {
            assert_eq!(
                [
                    accepts(mode, &ca, "db.internal"),
                    accepts(mode, &ca, "elsewhere"),
                    accepts(mode, &other_ca, "elsewhere"),
                ],
                expected,
                "{mode}"
            );
        }
        assert!(!accepts(SslMode::VerifyFull, &other_ca, "db.internal"));
    }

    #[test]
    fn modes_parse_as_written() {
        for mode in ["disable", "prefer", "require", "verify-ca", "verify-full"] {
            assert_eq!(mode.parse::<SslMode>().unwrap().as_str(), mode);
        }
        for bad in ["", "Require", "allow", "verify_full"] {
            assert!(bad.parse::<SslMode>().unwrap_err().contains("verify-full"));
        }
        assert_eq!(SslMode::default(), SslMode::Prefer);
    }

    #[test]
    fn a_root_cert_needs_a_mode_that_uses_it() {
        let ca = Some(Path::new("/ca.pem"));
        for mode in [SslMode::Disable, SslMode::Prefer, SslMode::Require] {
            assert!(check_root_cert(mode, ca).is_err(), "{mode}");
            assert!(check_root_cert(mode, None).is_ok(), "{mode}");
        }
        assert!(check_root_cert(SslMode::VerifyCa, ca).is_ok());
        assert!(check_root_cert(SslMode::VerifyFull, ca).is_ok());
    }

    #[test]
    fn unusable_root_cert_files_are_named() {
        let dir = std::env::temp_dir().join(format!("arneb-rdbms-tls-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("ca.pem");
        let missing = load_roots(Some(&path)).unwrap_err();
        assert!(missing.contains("ca.pem"), "{missing}");
        std::fs::write(&path, "not a certificate").unwrap();
        let empty = load_roots(Some(&path)).unwrap_err();
        assert!(empty.contains("no PEM certificate"), "{empty}");
        std::fs::write(&path, issue().0.pem()).unwrap();
        assert_eq!(load_roots(Some(&path)).unwrap().len(), 1);
        client_config(SslMode::VerifyFull, Some(path)).unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
