package com.runledger.security;

import com.runledger.api.ApiError;
import com.runledger.config.RunLedgerProperties;
import com.runledger.ledger.LedgerException;
import okhttp3.Dns;
import org.springframework.stereotype.Component;

import java.net.Inet4Address;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.UnknownHostException;
import java.util.List;
import java.util.Locale;

/**
 * Outbound SSRF protection for provider registration and runtime HTTP dispatch (FR-13 / C12).
 *
 * <p>Rejects non-http(s) schemes, embedded userinfo, unresolvable hosts, and any resolved
 * loopback, RFC1918 private, link-local / cloud metadata (169.254.0.0/16, fe80::/10),
 * CGNAT (100.64.0.0/10), IPv6 ULA (fc00::/7), multicast, or unspecified addresses —
 * unless the hostname is explicitly listed in {@code runledger.security.allowed-private-hosts}.</p>
 */
@Component
public class OutboundUrlValidator {

    private final RunLedgerProperties props;

    public OutboundUrlValidator(RunLedgerProperties props) {
        this.props = props;
    }

    public void validateProviderBaseUrl(String rawUrl) {
        if (rawUrl == null || rawUrl.isBlank()) {
            throw ssrfError("base_url is required");
        }
        URI uri;
        try {
            uri = new URI(rawUrl.trim());
        } catch (URISyntaxException e) {
            throw ssrfError("Malformed provider base_url");
        }
        String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
        if (!"http".equals(scheme) && !"https".equals(scheme)) {
            throw ssrfError("Provider base_url scheme must be http or https");
        }
        if (uri.getRawUserInfo() != null) {
            throw ssrfError("Provider base_url must not contain embedded credentials/userinfo");
        }
        String host = uri.getHost();
        if (host == null || host.isBlank()) {
            throw ssrfError("Provider base_url must include a valid host");
        }
        int port = uri.getPort();
        if (port != -1 && (port < 1 || port > 65535)) {
            throw ssrfError("Provider base_url port out of range");
        }
        if ("http".equals(scheme) && props.getSecurity().isRequireHttpsProviders() && !isAllowlisted(host)) {
            throw ssrfError("Plain HTTP provider URLs are disabled (require-https-providers=true)");
        }
        if (isAllowlisted(host)) {
            return;
        }
        InetAddress[] resolved;
        try {
            resolved = InetAddress.getAllByName(host);
        } catch (UnknownHostException e) {
            throw ssrfError("Provider host could not be resolved: " + host);
        }
        if (resolved.length == 0) {
            throw ssrfError("Provider host resolved to zero addresses: " + host);
        }
        for (InetAddress addr : resolved) {
            if (isDisallowedAddress(addr)) {
                throw ssrfError("Provider host resolves to a restricted/private address (" + host + ")");
            }
        }
    }

    /**
     * OkHttp {@link Dns} wrapper that re-validates every resolved address immediately before
     * TCP connect (defends against DNS rebinding to loopback/private/cloud-metadata IPs).
     */
    public Dns ssrfSafeDns() {
        return hostname -> {
            List<InetAddress> addresses = Dns.SYSTEM.lookup(hostname);
            if (!isAllowlisted(hostname)) {
                for (InetAddress addr : addresses) {
                    if (isDisallowedAddress(addr)) {
                        throw new UnknownHostException("SSRF guard blocked restricted address for host: " + hostname);
                    }
                }
            }
            return addresses;
        };
    }

    boolean isAllowlisted(String host) {
        String normalized = normalizeHost(host);
        for (String allowed : props.getSecurity().getAllowedPrivateHosts()) {
            if (allowed != null && !allowed.isBlank()
                    && normalized.equals(normalizeHost(allowed))) {
                return true;
            }
        }
        return false;
    }

    private static String normalizeHost(String host) {
        String h = host.trim().toLowerCase(Locale.ROOT);
        if (h.startsWith("[") && h.endsWith("]")) {
            h = h.substring(1, h.length() - 1);
        }
        return h;
    }

    static boolean isDisallowedAddress(InetAddress addr) {
        if (addr.isAnyLocalAddress()
                || addr.isLoopbackAddress()
                || addr.isLinkLocalAddress()
                || addr.isSiteLocalAddress()
                || addr.isMulticastAddress()) {
            return true;
        }
        byte[] raw = addr.getAddress();
        if (addr instanceof Inet4Address && raw.length == 4) {
            return isDisallowedIpv4(raw[0] & 0xFF, raw[1] & 0xFF);
        }
        if (addr instanceof Inet6Address && raw.length == 16) {
            // Unique Local Address (fc00::/7)
            if ((raw[0] & 0xFE) == 0xFC) {
                return true;
            }
            // IPv4-mapped IPv6 (::ffff:a.b.c.d)
            boolean v4Mapped = true;
            for (int i = 0; i < 10; i++) {
                if (raw[i] != 0) {
                    v4Mapped = false;
                    break;
                }
            }
            if (v4Mapped && (raw[10] & 0xFF) == 0xFF && (raw[11] & 0xFF) == 0xFF) {
                return isDisallowedIpv4(raw[12] & 0xFF, raw[13] & 0xFF);
            }
        }
        return false;
    }

    private static boolean isDisallowedIpv4(int b0, int b1) {
        if (b0 == 0 || b0 == 10 || b0 == 127) {
            return true;
        }
        if (b0 == 169 && b1 == 254) { // Cloud metadata / link-local
            return true;
        }
        if (b0 == 172 && (b1 >= 16 && b1 <= 31)) { // RFC1918
            return true;
        }
        if (b0 == 192 && b1 == 168) { // RFC1918
            return true;
        }
        if (b0 == 100 && (b1 >= 64 && b1 <= 127)) { // CGNAT RFC6598
            return true;
        }
        return b0 >= 224; // Multicast / reserved
    }

    private static LedgerException ssrfError(String msg) {
        return new LedgerException(ApiError.invalidRequest("ssrf_blocked", "base_url", msg));
    }
}
