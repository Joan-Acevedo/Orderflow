package com.orderflow.events;

import java.security.SecureRandom;
import java.util.Random;

/**
 * Generador de ULID (spec: github.com/ulid/spec): 48 bits de timestamp en milisegundos + 80 bits de
 * entropía, codificados en 26 caracteres de base32 Crockford.
 *
 * <p>Es el {@code id} del sobre CloudEvents y viaja como {@code message_id} de AMQP: la clave de
 * deduplicación. Se prefiere sobre UUIDv4 porque ordena lexicográficamente por tiempo de creación,
 * lo que hace legibles los listados de outbox y de mensajes procesados.
 */
public final class Ulid {

    private static final char[] ALPHABET = "0123456789ABCDEFGHJKMNPQRSTVWXYZ".toCharArray();
    private static final byte[] DECODE = buildDecodeTable();
    private static final long MAX_TIMESTAMP = (1L << 48) - 1;
    private static final SecureRandom RANDOM = new SecureRandom();

    private Ulid() {}

    public static String generate() {
        return generate(System.currentTimeMillis(), RANDOM);
    }

    // Visible para tests: permite fijar el reloj y la entropía.
    static String generate(long timestampMillis, Random random) {
        if (timestampMillis < 0 || timestampMillis > MAX_TIMESTAMP) {
            throw new IllegalArgumentException("El timestamp no cabe en 48 bits: " + timestampMillis);
        }
        char[] chars = new char[26];

        long t = timestampMillis;
        for (int i = 9; i >= 0; i--) {
            chars[i] = ALPHABET[(int) (t & 0x1F)];
            t >>>= 5;
        }

        byte[] entropy = new byte[10];
        random.nextBytes(entropy);
        // 80 bits → exactamente 16 grupos de 5
        int buffer = 0;
        int bits = 0;
        int pos = 10;
        for (byte b : entropy) {
            buffer = (buffer << 8) | (b & 0xFF);
            bits += 8;
            while (bits >= 5) {
                chars[pos++] = ALPHABET[(buffer >>> (bits - 5)) & 0x1F];
                bits -= 5;
            }
        }
        return new String(chars);
    }

    /** Recupera el timestamp en milisegundos codificado en los primeros 10 caracteres. */
    public static long timestampOf(String ulid) {
        if (ulid == null || ulid.length() != 26) {
            throw new IllegalArgumentException("Un ULID tiene 26 caracteres: " + ulid);
        }
        long t = 0;
        for (int i = 0; i < 10; i++) {
            char c = ulid.charAt(i);
            byte value = c < DECODE.length ? DECODE[c] : -1;
            if (value < 0) {
                throw new IllegalArgumentException("Carácter fuera del alfabeto Crockford: " + c);
            }
            t = (t << 5) | value;
        }
        // La spec limita el primer carácter a 0-7: 10 caracteres son 50 bits pero el
        // timestamp solo puede usar 48. Decodificar más sería aceptar un ULID inválido.
        if (t > MAX_TIMESTAMP) {
            throw new IllegalArgumentException("El timestamp decodificado excede 48 bits: " + ulid);
        }
        return t;
    }

    private static byte[] buildDecodeTable() {
        byte[] table = new byte[128];
        java.util.Arrays.fill(table, (byte) -1);
        for (int i = 0; i < ALPHABET.length; i++) {
            table[ALPHABET[i]] = (byte) i;
        }
        return table;
    }
}
