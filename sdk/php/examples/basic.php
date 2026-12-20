<?php
declare(strict_types=1);

// UNTESTED-NO-TOOLCHAIN example. Start a server first, then:
//   VAZI_PASSWORD=<redacted>

require __DIR__ . '/../vendor/autoload.php';

use Vazi\Client;
use Vazi\ConnectOptions;
use Vazi\Money;

$client = Client::connect(new ConnectOptions(
    port: (int) (getenv('VAZI_PORT') ?: 7654),
    username: 'admin',
    password: getenv('VAZI_PASSWORD') ?: '',
));
echo "connected database={$client->database} revision={$client->pinnedRevision} "
    . "role={$client->role}\n";
$client->query(
    'CREATE TABLE IF NOT EXISTS users '
    . '(id BIGINT PRIMARY KEY, name TEXT, balance MONEY(USD))'
);
$client->transaction(function (Client $tx): void {
    $tx->query('INSERT INTO users VALUES (?, ?, ?)', [1, 'Ibrahim', Money::of(1050, 'USD')]);
});
$res = $client->query('SELECT id, name, balance FROM users ORDER BY id');
foreach ($res->rows as $row) {
    print_r($row);
}
$client->ping();
$client->close();
