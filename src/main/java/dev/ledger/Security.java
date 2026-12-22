package dev.ledger;

import jakarta.servlet.*;
import jakarta.servlet.http.*;
import java.io.IOException;
import java.util.List;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.*;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.authentication.AnonymousAuthenticationFilter;
import org.springframework.web.filter.OncePerRequestFilter;

@Configuration
class Security {
    @Bean
    SecurityFilterChain filterChain(HttpSecurity http, @Value("${ALICE_TOKEN}") String alice,
                                 @Value("${BOB_TOKEN}") String bob) throws Exception {
        if (alice.length() < 32 || bob.length() < 32 || alice.equals(bob)) {
            throw new IllegalArgumentException("Provide distinct tokens of at least 32 characters");
        }
        var bearer = new OncePerRequestFilter() {
            @Override
            protected void doFilterInternal(HttpServletRequest req, HttpServletResponse res,
                                            FilterChain chain) throws IOException, ServletException {
                String header = req.getHeader("Authorization");
                String owner = ("Bearer " + alice).equals(header) ? "alice"
                             : ("Bearer " + bob).equals(header) ? "bob" : null;
                if (owner != null) {
                    SecurityContextHolder.getContext().setAuthentication(
                        UsernamePasswordAuthenticationToken.authenticated(owner, null, List.of()));
                }
                chain.doFilter(req, res);
            }
        };
        return http.csrf(c -> c.disable())
            .sessionManagement(s -> s.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
            .addFilterBefore(bearer, AnonymousAuthenticationFilter.class)
            .authorizeHttpRequests(a -> a.requestMatchers("/swagger-ui/**", "/swagger-ui.html",
                "/v3/api-docs/**", "/actuator/health", "/error").permitAll()
                .anyRequest().authenticated())
            .exceptionHandling(e -> e.authenticationEntryPoint((req, res, ex) -> {
                res.setHeader("WWW-Authenticate", "Bearer");
                res.setStatus(401);
            })).build();
    }
}
