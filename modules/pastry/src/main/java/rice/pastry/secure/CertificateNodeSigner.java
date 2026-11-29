package rice.pastry.secure;

import java.io.ByteArrayInputStream;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.Signature;
import java.security.cert.Certificate;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.time.Instant;
import rice.pastry.Id;
import rice.pastry.standard.NodeIdCertificate;

/**
 * The signer of a certified node: signs with the node's private key (RSA-2048 today, design decision Q3 (c)) and sends
 * the node's certificate as its credentials. {@link #verify} accepts a statement only if the credentials are a
 * certificate that the trusted CA issued for exactly the claimed id ({@link NodeIdCertificate#verify}) and that is
 * valid now, and the signature is correct under that certificate's key.
 */
public final class CertificateNodeSigner implements NodeSigner {

  private final PrivateKey key;
  private final X509Certificate nodeCertificate;
  private final X509Certificate caCertificate;
  private final byte[] credentials;

  /**
   * @param key the private key of {@code nodeCertificate}
   * @param nodeCertificate the node's certificate; its subject is the node id
   * @param caCertificate the trust anchor that issued it
   * @throws CertificateException if the certificate cannot be encoded
   */
  public CertificateNodeSigner(PrivateKey key, X509Certificate nodeCertificate, X509Certificate caCertificate)
      throws CertificateException {
    this.key = key;
    this.nodeCertificate = nodeCertificate;
    this.caCertificate = caCertificate;
    this.credentials = nodeCertificate.getEncoded();
  }

  /**
   * @param store a key store as {@code CertificateAuthorityTool -store} writes it, see {@link NodeIdCertificate}
   * @param keyPassword the password of the node's key
   */
  public static CertificateNodeSigner fromKeyStore(KeyStore store, char[] keyPassword) throws GeneralSecurityException {
    Certificate[] chain = store.getCertificateChain(NodeIdCertificate.NODE_KEY_ALIAS);
    Certificate ca = store.getCertificate(NodeIdCertificate.CA_CERT_ALIAS);
    if (chain == null || chain.length == 0 || !(chain[0] instanceof X509Certificate node)) {
      throw new CertificateException("The key store has no node certificate under '" + NodeIdCertificate.NODE_KEY_ALIAS + "'");
    }
    if (!(ca instanceof X509Certificate caCertificate)) {
      throw new CertificateException("The key store has no CA certificate under '" + NodeIdCertificate.CA_CERT_ALIAS + "'");
    }
    if (!(store.getKey(NodeIdCertificate.NODE_KEY_ALIAS, keyPassword) instanceof PrivateKey privateKey)) {
      throw new CertificateException("The key store has no private key under '" + NodeIdCertificate.NODE_KEY_ALIAS + "'");
    }
    return new CertificateNodeSigner(privateKey, node, caCertificate);
  }

  @Override
  public byte[] credentials() {
    return credentials.clone();
  }

  @Override
  public byte[] sign(byte[] data) throws GeneralSecurityException {
    Signature signer = Signature.getInstance(algorithmOf(key.getAlgorithm()));
    signer.initSign(key);
    signer.update(data);
    return signer.sign();
  }

  @Override
  public boolean verify(Id signerId, byte[] credentials, byte[] data, byte[] signature, long nowMillis) {
    try {
      X509Certificate certificate = (X509Certificate) CertificateFactory.getInstance("X.509")
          .generateCertificate(new ByteArrayInputStream(credentials));
      Id certifiedId = NodeIdCertificate.verify(certificate, caCertificate, Instant.ofEpochMilli(nowMillis));
      if (!certifiedId.equals(signerId)) return false;
      PublicKey publicKey = certificate.getPublicKey();
      Signature verifier = Signature.getInstance(algorithmOf(publicKey.getAlgorithm()));
      verifier.initVerify(publicKey);
      verifier.update(data);
      return verifier.verify(signature);
    } catch (GeneralSecurityException | RuntimeException e) {
      return false;
    }
  }

  private static String algorithmOf(String keyAlgorithm) throws CertificateException {
    return switch (keyAlgorithm) {
      case "RSA" -> "SHA256withRSA";
      case "EC" -> "SHA256withECDSA";
      default -> throw new CertificateException("Unsupported node key algorithm " + keyAlgorithm);
    };
  }

  @Override
  public String toString() {
    return "CertificateNodeSigner[" + nodeCertificate.getSubjectX500Principal() + "]";
  }
}
