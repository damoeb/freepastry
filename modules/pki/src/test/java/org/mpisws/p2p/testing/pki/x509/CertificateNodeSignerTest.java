package org.mpisws.p2p.testing.pki.x509;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.security.KeyPair;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.time.Instant;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mpisws.p2p.pki.x509.CertificateAuthorityTool;
import rice.pastry.Id;
import rice.pastry.secure.CertificateNodeSigner;
import rice.pastry.standard.NodeIdCertificate;

/** The signer of a certified node: a signature is valid only for a certificate that the CA issued for the signer's id. */
class CertificateNodeSignerTest {

  private static final char[] NO_PASSWORD = "".toCharArray();
  private static final byte[] DATA = {1, 2, 3, 4, 5};
  private static final Id ID = Id.build("1234567890ABCDEF1234567890ABCDEF12345678");
  private static final Id OTHER_ID = Id.build("EDCBA0987654321EDCBA0987654321EDCBA0987");

  private CertificateAuthorityTool ca;
  private CertificateNodeSigner signer;

  @BeforeEach
  void setUp() throws Exception {
    ca = newCa();
    signer = signerFor(ca, ID);
  }

  private static CertificateAuthorityTool newCa() throws Exception {
    KeyPair pair = CertificateAuthorityTool.generateKeyPair();
    Instant now = Instant.now();
    X509Certificate cert = CertificateAuthorityTool.generateNewCA("MyCA", now.minus(Duration.ofMinutes(1)),
        now.plus(Duration.ofDays(1)), 1, pair, CertificateAuthorityTool.DEFAULT_SIGNATURE_ALGORITHM);
    return new CertificateAuthorityTool(cert, pair);
  }

  /** a signer that trusts {@code authority}, with a node certificate for {@code id} that the same CA issued */
  private static CertificateNodeSigner signerFor(CertificateAuthorityTool authority, Id id) throws Exception {
    KeyPair keys = CertificateAuthorityTool.generateKeyPair();
    X509Certificate cert = authority.signNodeId(id, keys.getPublic());
    KeyStore store = KeyStore.getInstance(CertificateAuthorityTool.DEFAULT_KEYSTORE_TYPE);
    store.load(null, null);
    store.setKeyEntry(NodeIdCertificate.NODE_KEY_ALIAS, keys.getPrivate(), NO_PASSWORD, new Certificate[] {cert});
    store.setCertificateEntry(NodeIdCertificate.CA_CERT_ALIAS, authority.getCertificate());
    return CertificateNodeSigner.fromKeyStore(store, NO_PASSWORD);
  }

  private long now() {
    return System.currentTimeMillis();
  }

  @Test
  @DisplayName("a signature verifies for the id of the certificate, also at a node that has another certificate")
  void signatureVerifies() throws Exception {
    byte[] signature = signer.sign(DATA);
    CertificateNodeSigner verifier = signerFor(ca, OTHER_ID);

    assertTrue(verifier.verify(ID, signer.credentials(), DATA, signature, now()));
  }

  @Test
  @DisplayName("a signature does not verify for another id than the certificate's, or for other data")
  void wrongIdOrData() throws Exception {
    byte[] signature = signer.sign(DATA);

    assertFalse(signer.verify(OTHER_ID, signer.credentials(), DATA, signature, now()));
    assertFalse(signer.verify(ID, signer.credentials(), new byte[] {9}, signature, now()));
  }

  @Test
  @DisplayName("a tampered signature does not verify")
  void tamperedSignature() throws Exception {
    byte[] signature = signer.sign(DATA);
    signature[signature.length - 1] ^= 1;

    assertFalse(signer.verify(ID, signer.credentials(), DATA, signature, now()));
  }

  @Test
  @DisplayName("a certificate of another CA does not bind an id, even if its signature is correct")
  void certificateOfAnotherCa() throws Exception {
    CertificateNodeSigner impostor = signerFor(newCa(), ID);
    byte[] signature = impostor.sign(DATA);

    assertFalse(signer.verify(ID, impostor.credentials(), DATA, signature, now()));
  }

  @Test
  @DisplayName("a certificate is not valid after it expires")
  void expiredCertificate() throws Exception {
    byte[] signature = signer.sign(DATA);
    long afterExpiry = Instant.now().plus(Duration.ofDays(400)).toEpochMilli();

    assertFalse(signer.verify(ID, signer.credentials(), DATA, signature, afterExpiry));
  }

  @Test
  @DisplayName("garbage credentials do not verify and do not throw")
  void garbageCredentials() throws Exception {
    byte[] signature = signer.sign(DATA);

    assertFalse(signer.verify(ID, new byte[] {1, 2, 3}, DATA, signature, now()));
    assertFalse(signer.verify(ID, new byte[0], DATA, signature, now()));
  }

  @Test
  @DisplayName("credentials are a copy: the caller cannot change the signer's certificate")
  void credentialsAreACopy() {
    byte[] credentials = signer.credentials();
    credentials[0] ^= 1;

    assertFalse(java.util.Arrays.equals(credentials, signer.credentials()));
    assertArrayEquals(signer.credentials(), signer.credentials());
  }
}
