// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.etcdmetadata;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.cluster.etcd.EtcdConfig;
import com.delaymesh.cluster.etcd.EtcdKeys;
import com.delaymesh.cluster.etcd.NodeRecord;
import com.delaymesh.cluster.etcd.NodeStatus;
import com.delaymesh.cluster.etcd.RingRecord;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.cluster.etcd.TimeWheelStatus;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheelLifecycle;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Check 7: the format of the keys and the records, which nodes of other versions read. */
class RecordsTest {
    private static final JsonMapper JSON = new JsonMapper();
    private static final String NODE =
            "{'instance_id':'a3f9','host':'10.0.0.1','grpc_port':7001,'started_at':17,"
                    + "'status':'not_ready'}";
    private static final String WHEEL =
            "{'leader':'node-1','leader_instance':'a3f9c2e1','follower':'node-2',"
                    + "'hash_tag':'tw12-5','epoch':7,'status':'running',"
                    + "'switch_reason':'planned','lifecycle':'active'}";
    private static final String RING = "{'version':3,'tw_ids':['1','2']}";

    private static String quoted(String json) {
        return json.replace('\'', '"');
    }

    private static JsonNode json(String text) {
        return JSON.readTree(quoted(text));
    }

    @Test
    void recordsHaveTheDocumentedFormat() {
        NodeRecord node = new NodeRecord("a3f9", "10.0.0.1", 7_001, 17, NodeStatus.NOT_READY);
        assertEquals(json(NODE), json(node.toJson()));
        assertEquals(node, NodeRecord.parse(quoted(NODE)));

        TimeWheelRecord wheel =
                new TimeWheelRecord(
                        "node-1",
                        "a3f9c2e1",
                        "node-2",
                        "tw12-5",
                        7,
                        TimeWheelStatus.RUNNING,
                        SwitchReason.PLANNED,
                        TimeWheelLifecycle.ACTIVE,
                        Map.of());
        assertEquals(json(WHEEL), json(wheel.toJson()));
        assertEquals(wheel, TimeWheelRecord.parse(quoted(WHEEL)));

        RingRecord ring = new RingRecord(3, List.of("1", "2"));
        assertEquals(json(RING), json(ring.toJson()));
        assertEquals(ring, RingRecord.parse(quoted(RING)));
    }

    @Test
    void emptyFieldsAreLeftOut() {
        String text = "{'hash_tag':'tw1-0','epoch':0,'status':'unassigned','lifecycle':'creating'}";
        TimeWheelRecord wheel = TimeWheelRecord.parse(quoted(text));
        assertNull(wheel.leader());
        assertNull(wheel.leaderInstance());
        assertNull(wheel.follower());
        assertNull(wheel.switchReason());
        assertEquals(json(text), json(wheel.toJson()));
    }

    @Test
    void unknownFieldsOfATimeWheelSurviveAnUpdate() {
        String more =
                ",'zone':'z1','weights':[1,2.5,9007199254740993],'nested':{'a':{'b':null},'c':true}"
                        + ",'nothing':null}";
        String before = WHEEL.replace("}", more);
        TimeWheelRecord old = TimeWheelRecord.parse(quoted(before));
        TimeWheelRecord changed =
                new TimeWheelRecord(
                        "node-3",
                        old.leaderInstance(),
                        null,
                        old.hashTag(),
                        old.epoch() + 1,
                        old.status(),
                        old.switchReason(),
                        old.lifecycle(),
                        old.unknown());
        String expected =
                before.replace("node-1", "node-3")
                        .replace("'follower':'node-2',", "")
                        .replace("'epoch':7", "'epoch':8");
        assertEquals(json(expected), json(changed.toJson()));
        assertEquals(changed, TimeWheelRecord.parse(changed.toJson()));
    }

    @Test
    void otherRecordsIgnoreUnknownFields() {
        assertEquals(
                NodeRecord.parse(quoted(NODE)),
                NodeRecord.parse(quoted(NODE.replace("}", ",'zone':'z1'}"))));
        assertEquals(
                RingRecord.parse(quoted(RING)),
                RingRecord.parse(quoted(RING.replace("}", ",'zone':'z1'}"))));
    }

    private static Stream<String> invalid() {
        return Stream.of(
                "node:",
                "node:null",
                "node:[]",
                "node:{'secret-Lm42'",
                "node:" + NODE.replace("'instance_id':'a3f9',", ""),
                "node:" + NODE.replace("'10.0.0.1'", "5"),
                "node:" + NODE.replace("7001", "'secret-Lm42'"),
                "node:" + NODE.replace("not_ready", "secret-Lm42"),
                "node:" + NODE.replace("not_ready", "NOT_READY"),
                "wheel:" + WHEEL.replace("'hash_tag':'tw12-5',", ""),
                "wheel:" + WHEEL.replace("'epoch':7,", ""),
                "wheel:" + WHEEL.replace("'epoch':7", "'epoch':'7'"),
                "wheel:" + WHEEL.replace("'epoch':7", "'epoch':7.5"),
                "wheel:" + WHEEL.replace("'lifecycle':'active'", "'lifecycle':'secret-Lm42'"),
                "wheel:" + WHEEL.replace("'planned'", "'secret-Lm42'"),
                "wheel:" + WHEEL.replace("'node-2'", "{'a':'secret-Lm42'}"),
                "ring:" + RING.replace("'version':3,", ""),
                "ring:" + RING.replace("['1','2']", "'secret-Lm42'"),
                "ring:" + RING.replace("'2'", "2"),
                "ring:" + RING.replace(",'tw_ids':['1','2']", ""));
    }

    @ParameterizedTest
    @MethodSource("invalid")
    void rejectsInvalidRecords(String text) {
        Map<String, Function<String, Object>> parsers =
                Map.of(
                        "node", NodeRecord::parse,
                        "wheel", TimeWheelRecord::parse,
                        "ring", RingRecord::parse);
        int colon = text.indexOf(':');
        Function<String, Object> parser = parsers.get(text.substring(0, colon));
        String json = quoted(text.substring(colon + 1));
        IllegalArgumentException e =
                assertThrows(IllegalArgumentException.class, () -> parser.apply(json));
        for (Throwable t = e; t != null; t = t.getCause()) {
            assertFalse(t.toString().contains("Lm42"), t::toString);
        }
    }

    @Test
    void nullIsTheSameAsAMissingField() {
        String unassigned =
                "{'hash_tag':'tw12-5','epoch':7,'status':'unassigned','lifecycle':'active'";
        String nulls =
                ",'leader':null,'leader_instance':null,'follower':null,'switch_reason':null}";
        TimeWheelRecord record = TimeWheelRecord.parse(quoted(unassigned + nulls));
        assertEquals(TimeWheelRecord.parse(quoted(unassigned + "}")), record);
        assertEquals(json(unassigned + "}"), JSON.readTree(record.toJson()));
        assertThrows(
                IllegalArgumentException.class,
                () -> RingRecord.parse(quoted("{'version':3,'tw_ids':null}")));
    }

    @Test
    void keysHaveTheDocumentedFormat() {
        assertEquals("nodes/node-1.a_B", EtcdKeys.node("node-1.a_B"));
        assertEquals("nodes/" + "a".repeat(128), EtcdKeys.node("a".repeat(128)));
        assertEquals("workers/0", EtcdKeys.worker(0));
        assertEquals("workers/1023", EtcdKeys.worker(1_023));
        assertEquals("timewheels/12", EtcdKeys.timeWheel("12"));
        assertEquals("controller", EtcdKeys.CONTROLLER);
        assertEquals("ring", EtcdKeys.RING);
        assertEquals("config/next_tw_id", EtcdKeys.NEXT_TW_ID);
        assertThrows(IllegalArgumentException.class, () -> EtcdKeys.worker(-1));
        assertThrows(IllegalArgumentException.class, () -> EtcdKeys.worker(1_024));
        assertThrows(IllegalArgumentException.class, () -> EtcdKeys.node("a".repeat(129)));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "a/b", "../ring", "a b", "节点", "a\n", "a:1"})
    void rejectsNamesThatCouldBeOtherKeys(String name) {
        assertThrows(IllegalArgumentException.class, () -> EtcdKeys.node(name));
        assertThrows(IllegalArgumentException.class, () -> EtcdKeys.timeWheel(name));
    }

    @Test
    void theConfigurationDoesNotShowThePassword() {
        EtcdConfig config = new EtcdConfig(List.of("http://a:2379"), "user-Lm42", "pass-Lm42");
        assertFalse(config.toString().contains("Lm42"));
        assertTrue(config.toString().contains("http://a:2379"));
        assertThrows(
                IllegalArgumentException.class,
                () -> new EtcdConfig(List.of("http://a:2379"), "user", null));
        assertThrows(IllegalArgumentException.class, () -> new EtcdConfig(List.of(), null, null));
        for (String endpoint : List.of("a:2379", "http://a", "http://:2379", "ftp://a:2379", "")) {
            assertThrows(
                    IllegalArgumentException.class,
                    () -> new EtcdConfig(List.of(endpoint), null, null),
                    endpoint);
        }
    }
}
