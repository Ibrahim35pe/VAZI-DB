<?php
declare(strict_types=1);

// UNTESTED-NO-TOOLCHAIN: written, never run (no PHP interpreter here).

namespace Vazi\Tests;

use Vazi\Client;
use Vazi\ConnectOptions;
use Vazi\Decimal;
use Vazi\Money;
use Vazi\Percentage;
use Vazi\Uuid;
use Vazi\Values;
use Vazi\VaziError;
use PHPUnit\Framework\TestCase;

final class ClientTest extends TestCase
{
    public function testValueRoundTrip(): void
    {
        self::assertNull(Values::decode(Values::encode(null)));
        self::assertTrue(Values::decode(Values::encode(true)));
        self::assertSame(-9007199254740993, Values::decode(Values::encode(-9007199254740993)));
        self::assertSame(3.25, Values::decode(Values::encode(3.25)));
        self::assertSame('مرحبا', Values::decode(Values::encode('مرحبا')));
        $money = Values::decode(Values::encode(Money::of(-1050, 'USD')));
        self::assertSame('-1050', $money->minor);
        self::assertSame('USD', $money->currency);
        $decimal = Values::decode(Values::encode(Decimal::of(12345, 2)));
        self::assertSame('12345', $decimal->scaled);
        self::assertSame(2, $decimal->scale);
        $uuid = Uuid::parse('550e8400-e29b-41d4-a716-446655440000');
        self::assertSame(
            '550e8400-e29b-41d4-a716-446655440000',
            (string) Values::decode(Values::encode($uuid))
        );
        self::assertSame(1250, Values::decode(Values::encode(new Percentage(1250)))->percentX100);
        // i128 beyond PHP int range, via decimal strings.
        $big = new Money('-1267650600228229401496703205376', 'EGP'); // -(2^100)
        self::assertSame($big->minor, Values::decode(Values::encode($big))->minor);
    }

    public function testVaziErrorCode(): void
    {
        // Regression: VaziError must not redeclare Exception::$code with a
        // type (fatal at class load); $code and getCode() must agree.
        $e = new VaziError(1012, 'boom');
        self::assertSame(1012, $e->code);
        self::assertSame(1012, $e->getCode());
        self::assertSame('[VAZI-1012] boom', $e->getMessage());
    }

    public function testFrameHeader(): void
    {
        $frame = Client::encodeFrame(9, str_repeat("\0", 8));
        self::assertSame('EVP1', substr($frame, 0, 4));
        self::assertSame(9, ord($frame[5]));
    }

    /** Live conformance: VAZI_TEST_PORT + VAZI_PASSWORD with a server up. */
    public function testLiveConformance(): void
    {
        $port = getenv('VAZI_TEST_PORT');
        if ($port === false) {
            self::markTestSkipped('VAZI_TEST_PORT not set');
        }
        $client = Client::connect(new ConnectOptions(
            port: (int) $port,
            username: 'admin',
            password: getenv('VAZI_PASSWORD') ?: '',
        ));
        try {
            $client->query(
                'CREATE TABLE IF NOT EXISTS php_items '
                . '(id BIGINT PRIMARY KEY, price MONEY(USD), note TEXT)'
            );
            $client->query('DELETE FROM php_items');
            $stmt = $client->prepare('INSERT INTO php_items VALUES (?, ?, ?)');
            $stmt->execute([1, Money::of(1050, 'USD'), null]);
            $stmt->close();
            $res = $client->query('SELECT price, note FROM php_items WHERE id = ?', [1]);
            self::assertCount(1, $res->rows);
            self::assertSame('1050', $res->rows[0][0]->minor);
            self::assertNull($res->rows[0][1]);
            $client->ping();
        } finally {
            $client->close();
        }
    }
}
