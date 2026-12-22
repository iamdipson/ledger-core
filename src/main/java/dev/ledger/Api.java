package dev.ledger;

import jakarta.validation.Valid;
import jakarta.validation.constraints.*;
import java.security.Principal;
import java.util.*;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api")
class Api {
    private final Ledger ledger;

    Api(Ledger ledger) {
        this.ledger = ledger;
    }

    @PostMapping("/accounts")
    @ResponseStatus(HttpStatus.CREATED)
    public Ledger.Account create(Principal user) {
        return ledger.create(user.getName());
    }

    @GetMapping("/accounts/{id}")
    public Ledger.Account balance(Principal user, @PathVariable UUID id) {
        return ledger.account(id, user.getName());
    }

    @GetMapping("/accounts/{id}/transactions")
    public List<Ledger.Entry> history(Principal user, @PathVariable UUID id,
            @RequestParam(defaultValue = "50") @Min(1) @Max(100) int limit,
            @RequestParam(defaultValue = "0") @Min(0) int offset) {
        return ledger.history(id, user.getName(), limit, offset);
    }

    record Result(UUID id) {}

    @PostMapping("/transfers")
    public Result transfer(Principal user,
            @RequestHeader("Idempotency-Key") @Pattern(regexp = "[A-Za-z0-9._:-]{1,100}") String key,
            @Valid @RequestBody Ledger.Transfer transfer) throws InterruptedException {
        return new Result(ledger.transfer(user.getName(), key, transfer));
    }
}
