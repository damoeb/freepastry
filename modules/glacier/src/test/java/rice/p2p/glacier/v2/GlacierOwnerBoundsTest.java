package rice.p2p.glacier.v2;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigInteger;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.NoSuchAlgorithmException;
import java.security.PublicKey;
import java.security.spec.RSAPublicKeySpec;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import rice.environment.Environment;
import rice.p2p.commonapi.Id;
import rice.p2p.glacier.ErasureCodec;
import rice.p2p.glacier.Fragment;
import rice.p2p.glacier.VersionKey;
import rice.p2p.util.SecurityUtils;
import rice.pastry.commonapi.PastryIdFactory;

/**
 * What a peer can make a node verify with a manifest it signs under its own key: the key must be of a usual size,
 * and the expiration must not lie unreasonably far ahead.
 */
@DisplayName("GlacierDefaultPolicy owner key and expiration bounds")
class GlacierOwnerBoundsTest {
  private static final int NUM_FRAGMENTS = 4;
  private static final int NUM_SURVIVORS = 2;
  private static final long HOUR_MILLIS = 3_600_000L;
  private static final long YEAR_MILLIS = 365L * 24 * HOUR_MILLIS;

  private Environment env;
  private PastryIdFactory factory;
  private GlacierPolicy verifier;
  private Id applicationId;

  @BeforeEach
  void setUp() {
    env = Environment.directEnvironment(1);
    factory = new PastryIdFactory(env);
    verifier = policy(SecurityUtils.generateKeyAsymmetric());
    applicationId = factory.buildId("victim");
  }

  @AfterEach
  void tearDown() {
    env.destroy();
  }

  private GlacierPolicy policy(KeyPair keys) {
    return new GlacierDefaultPolicy(new ErasureCodec(NUM_FRAGMENTS, NUM_SURVIVORS, env), keys, factory, "glacier-bounds", env);
  }

  private static KeyPair keyPair(int bits) throws NoSuchAlgorithmException {
    KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
    generator.initialize(bits);
    return generator.generateKeyPair();
  }

  /** A manifest the owner of the keys signs for its own storage id, expiring at the given time. */
  private boolean isAccepted(KeyPair ownerKeys, long expiration) {
    GlacierPolicy owner = policy(ownerKeys);
    VersionKey key = new VersionKey(owner.storageId(applicationId), 0);
    Manifest manifest = new Manifest(new byte[32], new byte[][] {new byte[32]}, expiration, SecurityUtils.encodePublicKey(ownerKeys.getPublic()), applicationId.toByteArray());
    manifest.setSignature(SecurityUtils.sign(GlacierDefaultPolicy.signedBytes(key, manifest), ownerKeys.getPrivate()));
    return verifier.checkSignature(manifest, key);
  }

  private long now() {
    return env.getTimeSource().currentTimeMillis();
  }

  @Test
  @DisplayName("a manifest of a usual key and a sensible expiration is accepted")
  void acceptsAUsualKey() throws Exception {
    assertTrue(isAccepted(keyPair(2048), now() + HOUR_MILLIS));
  }

  @Test
  @DisplayName("a manifest under a 1024-bit key is rejected")
  void rejectsAWeakKey() throws Exception {
    assertFalse(isAccepted(keyPair(1024), now() + HOUR_MILLIS), "a 1024-bit owner key was accepted");
  }

  @Test
  @DisplayName("a manifest under a key above 4096 bits is rejected")
  void rejectsAHugeKey() throws Exception {
    assertFalse(isAccepted(keyPair(4352), now() + HOUR_MILLIS), "a 4352-bit owner key was accepted");
  }

  @Test
  @DisplayName("a manifest that expires a century ahead is rejected")
  void rejectsAnExpirationFarAhead() throws Exception {
    assertFalse(isAccepted(keyPair(2048), now() + 100 * YEAR_MILLIS), "an expiration 100 years ahead was accepted");
  }

  @Test
  @DisplayName("a manifest that expires at the end of time is rejected")
  void rejectsTheEndOfTime() throws Exception {
    assertFalse(isAccepted(keyPair(2048), Long.MAX_VALUE), "an expiration of Long.MAX_VALUE was accepted");
  }

  @Test
  @DisplayName("the objects of a node with a usual key can still be created and verified")
  void createdManifestsVerify() {
    KeyPair keys = SecurityUtils.generateKeyAsymmetric();
    GlacierPolicy owner = policy(keys);
    VersionKey key = new VersionKey(owner.storageId(applicationId), 0);
    DebugContent content = new DebugContent(applicationId, false, 0, new byte[] {1, 2, 3});
    Fragment[] fragments = owner.encodeObject(content, new boolean[] {true, true, true, true});

    Manifest[] manifests = owner.createManifests(key, content, fragments, now() + HOUR_MILLIS);

    assertTrue(verifier.checkSignature(manifests[0], key));
  }

  private static PublicKey keyWithExponent(long exponent) throws Exception {
    BigInteger modulus = BigInteger.ONE.shiftLeft(2100).add(BigInteger.valueOf(12345));
    return KeyFactory.getInstance("RSA").generatePublic(new RSAPublicKeySpec(modulus, BigInteger.valueOf(exponent)));
  }

  @Test
  @DisplayName("a public exponent that is even or very large is not acceptable, the usual 65537 and 3 are")
  void judgesTheExponent() throws Exception {
    assertTrue(GlacierDefaultPolicy.isAcceptableOwnerKey(keyWithExponent(65537)));
    assertTrue(GlacierDefaultPolicy.isAcceptableOwnerKey(keyWithExponent(3)));
    assertFalse(GlacierDefaultPolicy.isAcceptableOwnerKey(keyWithExponent(4)));
    assertFalse(GlacierDefaultPolicy.isAcceptableOwnerKey(keyWithExponent(Long.MAX_VALUE - 1)));
  }
}
