// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheelLifecycle;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class RecordsTest {
    private static final String NODE =
            "{\"instance_id\":\"i1\",\"host\":\"h1\",\"grpc_port\":9080,\"started_at\":17,"
                    + "\"status\":\"not_ready\"}";
    private static final String RING = "{\"version\":3,\"tw_ids\":[\"1\",\"2\"]}";
    private static final String UNASSIGNED =
            "{\"hash_tag\":\"tw1-0\",\"epoch\":0,\"status\":\"unassigned\","
                    + "\"lifecycle\":\"creating\"}";

    private static TimeWheelRecord timeWheel(Map<String, Object> unknown) {
        return new TimeWheelRecord(
                "node-1",
                "i1",
                "node-2",
                "tw1-0",
                7,
                TimeWheelStatus.RUNNING,
                SwitchReason.FAILOVER,
                TimeWheelLifecycle.ACTIVE,
                unknown);
    }

    @Test
    void writesTheDocumentedFormat() {
        NodeRecord node = new NodeRecord("i1", "h1", 9_080, 17, NodeStatus.NOT_READY);
        assertEquals(NODE, node.toJson());
        assertEquals(node, NodeRecord.parse(NODE));
        RingRecord ring = new RingRecord(3, List.of("1", "2"));
        assertEquals(RING, ring.toJson());
        assertEquals(ring, RingRecord.parse(RING));
        assertEquals(
                "{\"leader\":\"node-1\",\"leader_instance\":\"i1\",\"follower\":\"node-2\","
                        + "\"hash_tag\":\"tw1-0\",\"epoch\":7,\"status\":\"running\","
                        + "\"switch_reason\":\"failover\",\"lifecycle\":\"active\"}",
                timeWheel(Map.of()).toJson());
    }

    @Test
    void leavesOutEmptyFields() {
        TimeWheelRecord record = TimeWheelRecord.parse(UNASSIGNED);
        assertNull(record.leader());
        assertNull(record.switchReason());
        assertEquals(UNASSIGNED, record.toJson());
        assertEquals(record, TimeWheelRecord.parse(UNASSIGNED.replace("{", "{\"leader\":null,")));
    }

    @Test
    void keepsUnknownFieldsOfATimeWheel() {
        String more = ",\"a\":{\"b\":[1.50,12345678901234567890,null]},\"c\":null}";
        String json = UNASSIGNED.replace("}", more);
        TimeWheelRecord record = TimeWheelRecord.parse(json);
        assertEquals(json, record.toJson());
        assertFalse(record.toString().contains("1.50"));
        assertThrows(IllegalArgumentException.class, () -> timeWheel(Map.of("epoch", 8)));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "",
                "null",
                "[]",
                "\"secret",
                "{} {}",
                "{\"version\":1}",
                "{\"version\":1,\"tw_ids\":\"secret\"}",
                "{\"version\":1,\"tw_ids\":[null]}",
                "{\"version\":\"secret\",\"tw_ids\":[]}",
                "{\"version\":1.0,\"tw_ids\":[]}",
                "{\"version\":99999999999999999999,\"tw_ids\":[]}"
            })
    void rejectsAnInvalidRing(String json) {
        assertInvalid(RingRecord::parse, json);
    }

    @Test
    void rejectsInvalidFields() {
        assertInvalid(NodeRecord::parse, NODE.replace("not_ready", "secret"));
        assertInvalid(NodeRecord::parse, NODE.replace("not_ready", "NOT_READY"));
        assertInvalid(NodeRecord::parse, NODE.replace("9080", "3000000000"));
        assertInvalid(NodeRecord::parse, NODE.replace("\"h1\"", "null"));
        assertInvalid(
                TimeWheelRecord::parse, UNASSIGNED.replace("{", "{\"follower\":[\"secret\"],"));
        assertInvalid(
                TimeWheelRecord::parse, UNASSIGNED.replace("{", "{\"switch_reason\":\"secret\","));
    }

    private static void assertInvalid(Function<String, Object> parser, String json) {
        IllegalArgumentException e =
                assertThrows(IllegalArgumentException.class, () -> parser.apply(json), json);
        assertFalse(e.getMessage().contains("secret"), e::getMessage);
        assertNull(e.getCause());
    }

    @Test
    void valuesAreNotShown() {
        EtcdEntry entry = new EtcdEntry("k", "secret", 1, 2);
        assertEquals("EtcdEntry[key=k, createRevision=1, modRevision=2]", entry.toString());
        assertFalse(new Write.Put("k", "secret", 0).toString().contains("secret"));
    }

    @Test
    void conditionsNeedTheRevisionOfAnExistingKey() {
        assertThrows(IllegalArgumentException.class, () -> new Condition.Unchanged("k", 0));
        assertThrows(IllegalArgumentException.class, () -> new Condition.SameCreation("k", 0));
    }

    @Test
    void buildsKeys() {
        assertEquals("nodes/a.B-1_", EtcdKeys.node("a.B-1_"));
        assertEquals("timewheels/12", EtcdKeys.timeWheel("12"));
        assertEquals("workers/1023", EtcdKeys.worker(1_023));
        for (String id : new String[] {null, "", "a/b", "a\n", "é", "a".repeat(129)}) {
            assertThrows(IllegalArgumentException.class, () -> EtcdKeys.node(id));
            assertThrows(IllegalArgumentException.class, () -> EtcdKeys.timeWheel(id));
        }
        assertThrows(IllegalArgumentException.class, () -> EtcdKeys.worker(-1));
        assertThrows(IllegalArgumentException.class, () -> EtcdKeys.worker(1_024));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "a:1",
                "https://a:1",
                "http://a",
                "http://a:0",
                "http://a:65536",
                "http://a:1/",
                "http://user:secret@a:1",
                "http://a b:1"
            })
    void rejectsInvalidEndpoints(String endpoint) {
        IllegalArgumentException e =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> new EtcdConfig(List.of("http://a:1", endpoint), null, null));
        assertFalse(e.getMessage().contains("secret"));
    }

    @Test
    void needsTheUserNameAndThePassword() {
        List<String> endpoints = List.of("http://a:1", "http://[::1]:1");
        EtcdConfig config = new EtcdConfig(endpoints, "secret-user", "secret-password");
        assertFalse(config.toString().contains("secret"));
        assertTrue(config.toString().contains("http://a:1"));
        assertThrows(IllegalArgumentException.class, () -> new EtcdConfig(null, null, null));
        assertThrows(IllegalArgumentException.class, () -> new EtcdConfig(List.of(), null, null));
        assertThrows(IllegalArgumentException.class, () -> new EtcdConfig(endpoints, "u", null));
        assertThrows(IllegalArgumentException.class, () -> new EtcdConfig(endpoints, null, "p"));
        assertThrows(IllegalArgumentException.class, () -> new EtcdConfig(endpoints, "", ""));
        assertThrows(IllegalArgumentException.class, () -> EtcdStore.create(config, "a/b"));
    }
}
