package com.runledger.security;

import com.runledger.config.RunLedgerProperties;
import com.runledger.protocol.CanonicalJson;
import org.springframework.stereotype.Service;

import javax.crypto.Cipher;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.HexFormat;

/**
 * Cryptographic primitives for API key hashing, request/tool HMAC fingerprints, and AES-256-GCM
 * authenticated encryption (capture payloads and provider credentials).
 */
@Service
public class CryptoService {

    private static final int GCM_IV_BYTES = 12;
    private static final int GCM_TAG_BITS = 128;
    private static final HexFormat HEX = HexFormat.of();

    private final SecretKey aesKey;
    private final byte[] hmacKey;
    private final byte[] apiKeyPepper;
    private final SecureRandom random = new SecureRandom();

    public CryptoService(RunLedgerProperties properties) {
        RunLedgerProperties.Security sec = properties.getSecurity();
        if (sec.isRequireProductionSecrets()) {
            if (RunLedgerProperties.Security.DEV_ENCRYPTION_KEY.equals(sec.getEncryptionKeyBase64())
                    || RunLedgerProperties.Security.DEV_HMAC_KEY.equals(sec.getHmacKey())
                    || RunLedgerProperties.Security.DEV_PEPPER.equals(sec.getApiKeyPepper())) {
                throw new IllegalStateException(
                        "Refusing to start with default development security secrets when require-production-secrets=true");
            }
        }
        byte[] rawAes = Base64.getDecoder().decode(sec.getEncryptionKeyBase64());
        if (rawAes.length != 32) {
            throw new IllegalArgumentException("runledger.security.encryption-key-base64 must decode to 32 bytes");
        }
        this.aesKey = new SecretKeySpec(rawAes, "AES");
        this.hmacKey = sec.getHmacKey().getBytes(StandardCharsets.UTF_8);
        this.apiKeyPepper = sec.getApiKeyPepper().getBytes(StandardCharsets.UTF_8);
    }

    public byte[] hashApiKeySecret(String secret) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            md.update(apiKeyPepper);
            md.update((byte) ':');
            md.update(secret.getBytes(StandardCharsets.UTF_8));
            return md.digest();
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    public boolean constantTimeEquals(byte[] a, byte[] b) {
        return a != null && b != null && MessageDigest.isEqual(a, b);
    }

    public String randomTokenHex(int bytes) {
        byte[] buf = new byte[bytes];
        random.nextBytes(buf);
        return HEX.formatHex(buf);
    }

    public byte[] hmacSha256(byte[] payload) {
        return CanonicalJson.hmacSha256(hmacKey, payload);
    }

    public byte[] hmacSha256(String text) {
        return hmacSha256(text.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Encrypts plaintext with AES-256-GCM and binds {@code aad} for integrity.
     * Wire format: {@code [12-byte IV || ciphertext || 16-byte GCM tag]}.
     */
    public byte[] encrypt(byte[] plaintext, byte[] aad) {
        try {
            byte[] iv = new byte[GCM_IV_BYTES];
            random.nextBytes(iv);
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.ENCRYPT_MODE, aesKey, new GCMParameterSpec(GCM_TAG_BITS, iv));
            if (aad != null && aad.length > 0) {
                cipher.updateAAD(aad);
            }
            byte[] encrypted = cipher.doFinal(plaintext);
            byte[] combined = new byte[iv.length + encrypted.length];
            System.arraycopy(iv, 0, combined, 0, iv.length);
            System.arraycopy(encrypted, 0, combined, iv.length, encrypted.length);
            return combined;
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("AES-GCM encryption failed", e);
        }
    }

    public byte[] decrypt(byte[] combined, byte[] aad) {
        if (combined == null || combined.length < GCM_IV_BYTES + 16) {
            throw new IllegalArgumentException("Ciphertext too short");
        }
        try {
            byte[] iv = new byte[GCM_IV_BYTES];
            System.arraycopy(combined, 0, iv, 0, GCM_IV_BYTES);
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.DECRYPT_MODE, aesKey, new GCMParameterSpec(GCM_TAG_BITS, iv));
            if (aad != null && aad.length > 0) {
                cipher.updateAAD(aad);
            }
            return cipher.doFinal(combined, GCM_IV_BYTES, combined.length - GCM_IV_BYTES);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("AES-GCM decryption failed (tampered ciphertext or AAD mismatch)", e);
        }
    }

    /**
     * Computes deterministic Loop Guard tool call fingerprint per ADR-0008:
     * {@code HMAC-SHA256(server_hmac_key, "tool_call\0" + name + "\0" + canonical_args)}.
     */
    public byte[] toolCallFingerprint(String name, String rawArguments) {
        String canonicalArgs;
        try {
            Object parsed = CanonicalJson.mapper().readValue(
                    rawArguments == null ? "" : rawArguments, Object.class);
            canonicalArgs = CanonicalJson.canonicalJson(parsed);
        } catch (RuntimeException parseError) {
            canonicalArgs = "parse_error:" + (rawArguments == null ? "" : rawArguments);
        }
        String input = "tool_call\0" + (name == null ? "" : name) + "\0" + canonicalArgs;
        return hmacSha256(input);
    }

    public byte[] requestHmac(String canonicalBody) {
        return hmacSha256("req\0" + canonicalBody);
    }
}
