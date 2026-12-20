package com.vazi.jdbc;

// UNTESTED-NO-TOOLCHAIN: see EvpClient.java header. Source-complete,
// never compiled or run on the build machine (no Java toolchain).

import java.math.BigInteger;

/** VAZI Money value (minor units + ISO-4217 currency). */
public final class VaziMoney {
    public final BigInteger minor;
    public final String currency;

    public VaziMoney(BigInteger minor, String currency) {
        this.minor = minor;
        this.currency = currency;
    }

    public VaziMoney(long minor, String currency) {
        this(BigInteger.valueOf(minor), currency);
    }

    public static VaziMoney of(long minor, String currency) {
        return new VaziMoney(minor, currency);
    }

    // Value semantics (added in release-engineering pass, static review
    // only): without equals/hashCode, money values read back from a
    // ResultSet never compare equal to the value that was written.
    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof VaziMoney that)) {
            return false;
        }
        return minor.equals(that.minor) && currency.equals(that.currency);
    }

    @Override
    public int hashCode() {
        return 31 * minor.hashCode() + currency.hashCode();
    }

    @Override
    public String toString() {
        return new java.math.BigDecimal(minor, 2).toPlainString() + " " + currency;
    }
}
