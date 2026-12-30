package marketplace.filter;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.Arrays;
import java.util.HashSet;

import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.json.JsonMapper;

final class FilterJson {
    private static final JsonMapper JSON = JsonMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS, DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
            .build();

    static boolean allowed(byte[] key, byte[] value, byte[] catalog, String position) {
        var product = parse(value);
        if (!validProduct(product)) {
            System.out.println("Invalid product JSON or fields" + position);
            return false;
        }
        var id = product.get("product_id").textValue();
        if (!Arrays.equals(key, id.getBytes(StandardCharsets.UTF_8))) {
            System.out.println("Product key mismatch" + position);
            return false;
        }
        var snapshot = parse(catalog);
        var banned = bannedIds(snapshot);
        if (banned == null) {
            System.out.println("Missing or invalid catalog" + position);
            return false;
        }
        boolean allowed = !banned.contains(id);
        System.out.println("Product" + position + ", catalog revision " + snapshot.get("revision")
                + ", allowed " + (allowed ? "True" : "False"));
        return allowed;
    }

    private static JsonNode parse(byte[] value) {
        if (value == null) {
            return null;
        }
        try {
            var text = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(value));
            return JSON.readTree(text.toString());
        } catch (IOException e) {
            return null;
        }
    }

    private static boolean validProduct(JsonNode product) {
        if (product == null || !hasText(product.path("product_id")) || !hasText(product.path("name"))
                || !hasText(product.path("category"))) {
            return false;
        }
        var price = product.path("price");
        var amount = price.path("amount");
        var currency = price.path("currency");
        if (product.hasNonNull("updated_at")) {
            try {
                OffsetDateTime.parse(product.get("updated_at").asText());
            } catch (DateTimeParseException e) {
                return false;
            }
        }
        return hasText(currency) && currency.textValue().length() == 3 && amount.isNumber()
                && amount.decimalValue().abs().setScale(2, RoundingMode.HALF_UP)
                        .compareTo(BigDecimal.valueOf(1_000_000_000_000L)) < 0;
    }

    private static HashSet<String> bannedIds(JsonNode snapshot) {
        if (snapshot == null || !snapshot.path("product_ids").isArray()) {
            return null;
        }
        var revision = snapshot.path("revision");
        var updated = snapshot.path("updated_at").asText();
        if (!revision.isIntegralNumber() || !revision.canConvertToLong() || revision.longValue() <= 0
                || !updated.endsWith("Z")) {
            return null;
        }
        try {
            Instant.parse(updated);
        } catch (DateTimeParseException e) {
            return null;
        }
        var ids = new HashSet<String>();
        for (var id : snapshot.get("product_ids")) {
            if (!hasText(id) || !ids.add(id.textValue())) {
                return null;
            }
        }
        return ids;
    }

    private static boolean hasText(JsonNode value) {
        return value.isTextual() && !value.textValue().isBlank();
    }
}
