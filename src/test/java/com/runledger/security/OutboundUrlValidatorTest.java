package com.runledger.security;

import com.runledger.config.RunLedgerProperties;
import com.runledger.ledger.LedgerException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.net.UnknownHostException;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OutboundUrlValidatorTest {

    @ParameterizedTest
    @ValueSource(strings = {
            "http://127.0.0.1:8080/v1",
            "http://localhost:9099/v1",
            "http://169.254.169.254/latest/meta-data/",
            "http://10.0.0.1/v1",
            "http://172.16.5.4/v1",
            "http://192.168.1.10/v1",
            "http://100.64.0.1/v1",
            "http://0.0.0.0/v1",
            "http://[::1]:8080/v1",
            "http://[fc00::1]/v1",
            "http://[fe80::1]/v1",
            "http://[::ffff:169.254.169.254]/v1",
            "http://user:pass@1.1.1.1/v1",
            "file:///etc/passwd",
            "ftp://1.1.1.1/v1"
    })
    void defaultEmptyAllowlistBlocksPrivateLoopbackMetadataAndMalformedUrls(String blockedUrl) {
        RunLedgerProperties props = new RunLedgerProperties();
        OutboundUrlValidator validator = new OutboundUrlValidator(props);

        assertThatThrownBy(() -> validator.validateProviderBaseUrl(blockedUrl))
                .isInstanceOf(LedgerException.class)
                .satisfies(ex -> {
                    LedgerException le = (LedgerException) ex;
                    org.assertj.core.api.Assertions.assertThat(le.apiError().httpStatus()).isEqualTo(400);
                    org.assertj.core.api.Assertions.assertThat(le.apiError().code()).isEqualTo("ssrf_blocked");
                });
    }

    @Test
    void allowsPublicIpAndEnforcesOptionalRequireHttps() {
        RunLedgerProperties props = new RunLedgerProperties();
        OutboundUrlValidator validator = new OutboundUrlValidator(props);

        assertThatCode(() -> validator.validateProviderBaseUrl("https://1.1.1.1/v1")).doesNotThrowAnyException();
        assertThatCode(() -> validator.validateProviderBaseUrl("http://1.1.1.1/v1")).doesNotThrowAnyException();

        props.getSecurity().setRequireHttpsProviders(true);
        assertThatThrownBy(() -> validator.validateProviderBaseUrl("http://1.1.1.1/v1"))
                .isInstanceOf(LedgerException.class);
        assertThatCode(() -> validator.validateProviderBaseUrl("https://1.1.1.1/v1")).doesNotThrowAnyException();
    }

    @Test
    void explicitAllowlistPermitsOnlyListedHostWhileStillBlockingMetadataAndPrivateIps() throws Exception {
        RunLedgerProperties props = new RunLedgerProperties();
        props.getSecurity().setAllowedPrivateHosts(List.of("127.0.0.1"));
        OutboundUrlValidator validator = new OutboundUrlValidator(props);

        assertThatCode(() -> validator.validateProviderBaseUrl("http://127.0.0.1:9099/v1")).doesNotThrowAnyException();
        assertThatThrownBy(() -> validator.validateProviderBaseUrl("http://169.254.169.254/latest/meta-data/"))
                .isInstanceOf(LedgerException.class);
        assertThatThrownBy(() -> validator.validateProviderBaseUrl("http://10.0.0.5/v1"))
                .isInstanceOf(LedgerException.class);

        // DNS-rebinding runtime guard rejects private/metadata IPs before TCP connect!
        assertThatThrownBy(() -> validator.ssrfSafeDns().lookup("169.254.169.254"))
                .isInstanceOf(UnknownHostException.class)
                .hasMessageContaining("SSRF");
        assertThatCode(() -> validator.ssrfSafeDns().lookup("127.0.0.1")).doesNotThrowAnyException();
    }
}
