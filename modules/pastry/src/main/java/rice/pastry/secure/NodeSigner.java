package rice.pastry.secure;

import java.security.GeneralSecurityException;
import rice.pastry.Id;

/**
 * Signs statements in the name of the local node, and checks statements of any node (design 2b, 6). One service
 * for the root receipts of secure routing and, later, the signed envelope of applications.
 *
 * <p>In certified mode this is {@link CertificateNodeSigner}: the node's key and certificate, checked against the
 * CA. In the direct simulator it is {@link SimulatedSigner}, deterministic. Implementations are thread-safe:
 * {@link #sign} runs on the processing thread, {@link #verify} on the selector thread.
 */
public interface NodeSigner {

  /**
   * @return what a verifier needs, besides the signer's id, to check a signature: the certificate of the node
   *     (X.509, DER) in certified mode; may be empty. Sent along with every signed statement, since the verifier
   *     is usually no TLS peer of the signer.
   */
  byte[] credentials();

  /**
   * @param data the bytes to sign
   * @return the signature of the local node over data
   * @throws GeneralSecurityException if the key cannot sign
   */
  byte[] sign(byte[] data) throws GeneralSecurityException;

  /**
   * @param signerId the id the statement claims to come from
   * @param credentials the credentials the signer sent along
   * @param data the signed bytes
   * @param signature the signature
   * @param nowMillis the time to check the validity of the credentials against
   * @return true only if the credentials bind signerId to a key (certified: a certificate that the CA issued for
   *     this id, valid now) and the signature of that key over data is correct; never throws for bad input
   */
  boolean verify(Id signerId, byte[] credentials, byte[] data, byte[] signature, long nowMillis);
}
