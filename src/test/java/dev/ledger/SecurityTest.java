package dev.ledger;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

class SecurityTest {
    @ParameterizedTest
    @CsvSource({"8,32,b", "32,8,b", "32,32,a"})
    void refusesShortOrIdenticalCredentials(int first, int second, String symbol) {
        var http = mock(HttpSecurity.class);
        assertThatThrownBy(() -> new Security().filterChain(http, "a".repeat(first), symbol.repeat(second)))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("distinct tokens");
    }
}
