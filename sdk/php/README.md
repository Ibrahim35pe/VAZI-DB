# Vazi DB PHP SDK — UNTESTED-NO-TOOLCHAIN

> **Status: UNTESTED-NO-TOOLCHAIN.** Source-complete VZP/1 client
> mirroring the tested Rust/TypeScript/Python SDKs (framing + CRC-32,
> HELLO/AUTH, typed query params/results incl. money/decimal/uuid/
> null, prepared statements, transactions, ping, coded errors), but
> **no PHP interpreter exists on the build machine**, so it has never
> been parsed or run. Unproven until `vendor/bin/phpunit` passes,
> including the live test. Hand-reviewed + brace-balance checked only.

## Install

```bash
composer require vazi/vazi-php   # once published; today use a path repository
```

PHP 8.1+, zero runtime dependencies (no bcmath/gmp needed — i128
money/decimal use decimal strings with pure-PHP conversion).

## Usage

```php
use Vazi\Client;
use Vazi\ConnectOptions;
use Vazi\Money;

$client = Client::connect(new ConnectOptions(
    username: 'admin',
    password: getenv('VAZI_PASSWORD'),
    // schemaRevision: 2, // pin a schema revision
));
$res = $client->query('SELECT id, balance FROM users WHERE id = ?', [1]);
$stmt = $client->prepare('INSERT INTO users VALUES (?, ?, ?)');
$stmt->execute([2, 'Sara', Money::of(20000, 'USD')]);
$client->transaction(function (Client $tx): void {
    $tx->query('UPDATE users SET balance = ? WHERE id = ?', [Money::of(1, 'USD'), 2]);
}, 'serializable');
$client->ping(); // heartbeat: renews the session lease
$client->close();
```

Errors are `Vazi\VaziError` with the stable numeric `$code`.
Plain PHP values map as: null/bool/int/float/string/DateTimeImmutable;
semantic types are `Money/Decimal/Uuid/Json/Email/Phone/Percentage/
GeoPoint/Binary/Int16/Int32/UInt64/Date/TimeOfDay` (money/decimal/
uint64 carry decimal strings for exact i128). Plain TCP only — TLS
is planned (docs/VZP_PROTOCOL.md).

## Tests (not yet run anywhere)

```bash
composer install
vendor/bin/phpunit                                            # unit round-trips
VAZI_TEST_PORT=7654 VAZI_PASSWORD=... vendor/bin/phpunit    # + live conformance
```
