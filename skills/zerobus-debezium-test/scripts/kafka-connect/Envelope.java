// Envelope: a Kafka Connect transform that gives a Debezium record the change log's row, as Debezium Server's Zerobus
// sink writes it (payload.mode=envelope): target_table, destination, partition, operation, idempotency_key, key, value,
// source_position, headers. The Zerobus Kafka API ingests a record's value alone as the row, so everything goes into
// it; a VARIANT column is sent as JSON text (Zerobus takes no map for one), rendered by Connect's JsonConverter
// (schemas off), as Debezium Server's json format renders it.
//   destination      the record's topic (<prefix>.<schema>.<table>)
//   operation        create, update, delete or read, from the event's op
//   key, value       the record's key and the whole event (before, after, source, op, ts_ms, ...), JSON text
//   source_position  the connector's source offset (its position in the source), JSON text; idempotency_key the same
//                    text: a record replayed from an offset carries the offset it came from
//   target_table     the topic routed by target.regex / target.replacement (String.replaceFirst), and the record's new
//                    topic: the table Zerobus writes it to (BRONZE=shared: every topic to one; per-table: its own)
//   partition, headers  null (no partition or header is kept)
// A record whose value is no event (a tombstone, a heartbeat: no op) is dropped.
//   transforms.envelope.type=lfc.connect.Envelope
//   transforms.envelope.target.regex=.*
//   transforms.envelope.target.replacement=main.s.cdc_log
package lfc.connect;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.ConnectRecord;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.json.JsonConverter;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.transforms.Transformation;

public class Envelope<R extends ConnectRecord<R>> implements Transformation<R> {
    static final Schema ROW = SchemaBuilder.struct().name("lfc.cdc_log")
        .field("target_table", Schema.STRING_SCHEMA).field("destination", Schema.STRING_SCHEMA)
        .field("partition", Schema.OPTIONAL_INT32_SCHEMA).field("operation", Schema.STRING_SCHEMA)
        .field("idempotency_key", Schema.OPTIONAL_STRING_SCHEMA).field("key", Schema.OPTIONAL_STRING_SCHEMA)
        .field("value", Schema.OPTIONAL_STRING_SCHEMA).field("source_position", Schema.OPTIONAL_STRING_SCHEMA)
        .field("headers", Schema.OPTIONAL_STRING_SCHEMA).build();
    static final Map<String, String> OPS = Map.of("c", "create", "u", "update", "d", "delete", "r", "read");

    private String regex, replacement;
    private final JsonConverter json = new JsonConverter();

    @Override public void configure(Map<String, ?> props) {
        regex = (String) props.get("target.regex");
        replacement = (String) props.get("target.replacement");
        Map<String, Object> c = new HashMap<>(); c.put("schemas.enable", "false"); c.put("converter.type", "value");
        json.configure(c);
    }

    private String text(String topic, Schema schema, Object x) {
        return x == null ? null : new String(json.fromConnectData(topic, schema, x), StandardCharsets.UTF_8);
    }

    @Override public R apply(R record) {
        if (!(record.value() instanceof Struct)) return null;   // a tombstone: no event
        Struct in = (Struct) record.value();
        if (in.schema().field("op") == null || in.get("op") == null) return null;   // a heartbeat, a schema change
        String op = OPS.get(in.getString("op"));
        if (op == null) return null;   // a truncate or message event: no row change
        String topic = record.topic(), target = topic.replaceFirst(regex, replacement);   // replaceAll: ".*" twice
        String position = record instanceof SourceRecord && ((SourceRecord) record).sourceOffset() != null
            ? text(topic, null, ((SourceRecord) record).sourceOffset()) : null;
        Struct row = new Struct(ROW).put("target_table", target).put("destination", topic).put("operation", op)
            .put("idempotency_key", position).put("key", text(topic, record.keySchema(), record.key()))
            .put("value", text(topic, in.schema(), in)).put("source_position", position);
        return record.newRecord(target, record.kafkaPartition(), record.keySchema(), record.key(), ROW, row,
                                record.timestamp());
    }

    @Override public ConfigDef config() {
        return new ConfigDef()
            .define("target.regex", ConfigDef.Type.STRING, ConfigDef.Importance.HIGH, "topics to route (replaceFirst)")
            .define("target.replacement", ConfigDef.Type.STRING, ConfigDef.Importance.HIGH, "the table: catalog.schema.table");
    }
    @Override public void close() { json.close(); }
}
