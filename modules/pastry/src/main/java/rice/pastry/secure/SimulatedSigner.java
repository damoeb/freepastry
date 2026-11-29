package rice.pastry.secure;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import rice.pastry.Id;

/**
 * The signer of the direct simulator: deterministic and cheap. A node "signs" with an HMAC under a secret that is
 * derived from the run's secret and the node's id; the verifier derives the same secret. A node object that is
 * written not to forge anything (the harness's malicious nodes) therefore cannot make an honest node's signature, and
 * a run with the same seed stays byte-identical. Not a security mechanism: whoever has the run secret can sign for
 * every node.
 */
public final class SimulatedSigner implements NodeSigner {

  private static final String ALGORITHM = "HmacSHA256";

  private final Id id;
  private final byte[] runSecret;

  /**
   * @param id the id of the node that signs
   * @param runSecret the secret of the whole run, for example its seed
   */
  public SimulatedSigner(Id id, String runSecret) {
    this.id = id;
    this.runSecret = runSecret.getBytes(StandardCharsets.UTF_8);
  }

  @Override
  public byte[] credentials() {
    return new byte[0];
  }

  @Override
  public byte[] sign(byte[] data) throws GeneralSecurityException {
    return mac(secretOf(id), data);
  }

  @Override
  public boolean verify(Id signerId, byte[] credentials, byte[] data, byte[] signature, long nowMillis) {
    try {
      return MessageDigest.isEqual(mac(secretOf(signerId), data), signature);
    } catch (GeneralSecurityException e) {
      return false;
    }
  }

  private byte[] secretOf(Id signerId) throws GeneralSecurityException {
    return mac(runSecret, signerId.toByteArray());
  }

  private static byte[] mac(byte[] key, byte[] data) throws GeneralSecurityException {
    Mac mac = Mac.getInstance(ALGORITHM);
    mac.init(new SecretKeySpec(key, ALGORITHM));
    return mac.doFinal(data);
  }
}
