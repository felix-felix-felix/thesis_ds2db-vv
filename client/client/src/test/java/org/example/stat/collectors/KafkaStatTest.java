package org.example.stat.collectors;

import org.example.conf.StreamTopicTable;
import org.example.connection.Executor;
import org.example.connection.Executors.KafkaConsumer;
import org.example.connection.Executors.SimulateKafkaConsumer;
import org.example.sql.*;
import org.junit.jupiter.api.Test;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;


public class KafkaStatTest {

    @Test
    public void testKafkaStatWithEmptyTopic() throws InterruptedException {
        List<List<String>> testData = List.of(); // empty
        String testTopic = "emptyTopic";
        Executor executor = new Executor();
        KafkaConsumer testConsumer = new SimulateKafkaConsumer(testData);
        executor.setKafkaTestConsumer(testConsumer, testTopic);
        UniversalStat universalStat = new UniversalStat();

        KafkaStat kafkaStat = new KafkaStat(universalStat, executor);
        kafkaStat.monitorCol(testTopic, 0);
        Thread.sleep(100);
        kafkaStat.unmonitorCol(testTopic, 0);

        assertNull(universalStat.getStat("kafka." + testTopic + ".key[0]"));
    }


    @Test
    public void testKafkaStatContainsEntryNumCol() throws InterruptedException {
        List<List<String>> testData = List.of(
                List.of("10", "A", "100"),
                List.of("20", "B", "200"),
                List.of("30", "A", "300"),
                List.of("40", "B", "400")
        );
        String testTopic = "testTopic";
        Executor executor = new Executor();
        KafkaConsumer testConsumer = new SimulateKafkaConsumer(testData);
        executor.setKafkaTestConsumer(testConsumer, testTopic);
        UniversalStat universalStat = new UniversalStat();

        KafkaStat kafkaStat = new KafkaStat(universalStat, executor);
        int pos = 0;
        kafkaStat.monitorCol(testTopic, pos);
        Thread.sleep(100);
        kafkaStat.unmonitorCol(testTopic, pos);

        System.out.println(universalStat);
        assertTrue(universalStat.getStat("kafka." + testTopic + ".key[" + pos + "]" ) != null);
        assertTrue(universalStat.statExists("kafka", testTopic, "key[" + String.valueOf(pos) + "]"));
    }
    @Test
    public void testKafkaStatContainsEntryStringCol() throws InterruptedException {
        List<List<String>> testData = List.of(
                List.of("10", "A", "100"),
                List.of("20", "B", "200"),
                List.of("30", "A", "300"),
                List.of("40", "B", "400")
        );
        String testTopic = "testTopic";
        Executor executor = new Executor();
        KafkaConsumer testConsumer = new SimulateKafkaConsumer(testData);
        executor.setKafkaTestConsumer(testConsumer, testTopic);
        UniversalStat universalStat = new UniversalStat();

        KafkaStat kafkaStat = new KafkaStat(universalStat, executor);
        int pos = 1;
        kafkaStat.monitorCol(testTopic, pos);
        Thread.sleep(1000);
        kafkaStat.unmonitorCol(testTopic, pos);

        System.out.println(universalStat);
        assertTrue(universalStat.getStat("kafka." + testTopic + ".key[" + pos + "]" ) != null);
    }

    @Test
    public void testKafkaStatContainsEntryMultipleColums() throws InterruptedException {
        List<List<String>> testData = List.of(
                List.of("10", "A", "100"),
                List.of("20", "B", "200"),
                List.of("30", "A", "300"),
                List.of("40", "B", "400")
        );
        String testTopic = "testTopic";
        Executor executor = new Executor();
        KafkaConsumer testConsumer = new SimulateKafkaConsumer(testData);
        executor.setKafkaTestConsumer(testConsumer, testTopic);
        UniversalStat universalStat = new UniversalStat();

        KafkaStat kafkaStat = new KafkaStat(universalStat, executor);
        List<Integer> pos = List.of(0,1,2,2);
        kafkaStat.monitorCol(testTopic, pos);
        Thread.sleep(100);
        kafkaStat.unmonitorCol(testTopic, pos);

        System.out.println(universalStat);
        for (Integer i : pos) {
            assertTrue(universalStat.getStat("kafka." + testTopic + ".key[" + i + "]" ) != null);
        }
    }

    @Test
    public void testKafkaStatFrequencyCount() throws InterruptedException {
        List<List<String>> testData = List.of(
                List.of("1", "A", "X"),
                List.of("2", "A", "X"),
                List.of("3", "B", "X"),
                List.of("4", "A", "Y")
        );
        String testTopic = "freqTopic";
        Executor executor = new Executor();
        KafkaConsumer testConsumer = new SimulateKafkaConsumer(testData);
        executor.setKafkaTestConsumer(testConsumer, testTopic);
        UniversalStat universalStat = new UniversalStat();

        KafkaStat kafkaStat = new KafkaStat(universalStat, executor);
        kafkaStat.monitorCol(testTopic, 1); // column with A/B
        Thread.sleep(100);
        kafkaStat.unmonitorCol(testTopic, 1);

        var stat = universalStat.getStat("kafka." + testTopic + ".key[1]");
        assertNotNull(stat);
        assertTrue(stat.getValueDistribution().get("A") >= 2);
        assertTrue(stat.getValueDistribution().get("B") >= 1);
    }
    @Test
    public void testKafkaStatWithInvalidColumnIndex() throws InterruptedException {
        List<List<String>> testData = List.of(
                List.of("10", "A", "100")
        );
        String testTopic = "invalidColTopic";
        Executor executor = new Executor();
        KafkaConsumer testConsumer = new SimulateKafkaConsumer(testData);
        executor.setKafkaTestConsumer(testConsumer, testTopic);
        UniversalStat universalStat = new UniversalStat();

        KafkaStat kafkaStat = new KafkaStat(universalStat, executor);
        kafkaStat.monitorCol(testTopic, 99);
        Thread.sleep(100);
        kafkaStat.unmonitorCol(testTopic, 99);
        System.out.println(universalStat);

        assertNull(universalStat.getStat("kafka." + testTopic + ".key[99]"));
    }

    @Test
    public void testKafkaStatMultipleMonitoringCalls() throws InterruptedException {
        List<List<String>> testData = List.of(
                List.of("1", "X"),
                List.of("2", "Y")
        );
        String testTopic = "multiMonitorTopic";
        Executor executor = new Executor();
        KafkaConsumer testConsumer = new SimulateKafkaConsumer(testData);
        executor.setKafkaTestConsumer(testConsumer, testTopic);
        UniversalStat universalStat = new UniversalStat();

        KafkaStat kafkaStat = new KafkaStat(universalStat, executor);
        kafkaStat.monitorCol(testTopic, 0);
        kafkaStat.monitorCol(testTopic, 1);
        Thread.sleep(200);

        kafkaStat.unmonitorCol(testTopic, List.of(0,1));
        assertNotNull(universalStat.getStat("kafka." + testTopic + ".key[0]"));
        assertNotNull(universalStat.getStat("kafka." + testTopic + ".key[1]"));
    }



    @Test
    public void testKafkaStatWithNullValues() throws InterruptedException {
        List<List<String>> testData = List.of(
                List.of("1", null, "X"),
                List.of("2", "A", "Y"),
                List.of("3", null, "Z")
        );
        String testTopic = "nullValuesTopic";
        Executor executor = new Executor();
        KafkaConsumer testConsumer = new SimulateKafkaConsumer(testData);
        executor.setKafkaTestConsumer(testConsumer, testTopic);
        UniversalStat universalStat = new UniversalStat();

        KafkaStat kafkaStat = new KafkaStat(universalStat, executor);
        kafkaStat.monitorCol(testTopic, 1);
        Thread.sleep(100);
        kafkaStat.unmonitorCol(testTopic, 1);

        var stat = universalStat.getStat("kafka." + testTopic + ".key[1]");
        assertNotNull(stat);
        assertTrue(stat.getValueDistribution().containsKey("A"));
    }
    @Test
    public void testKafkaStatSelect() throws InterruptedException {
        List<List<String>> testData = List.of(
                List.of("1", "A", "X"),
                List.of("2", "A", "Y"),
                List.of("3", "a", "Z")
        );
        String testTopic = "testTopic";
        Executor executor = new Executor();
        KafkaConsumer testConsumer = new SimulateKafkaConsumer(testData);
        executor.setKafkaTestConsumer(testConsumer, testTopic);
        UniversalStat universalStat = new UniversalStat();

        KafkaStat kafkaStat = new KafkaStat(universalStat, executor);
        kafkaStat.monitorCol(testTopic, 1);
        Thread.sleep(100);
        kafkaStat.unmonitorCol(testTopic, 1);
        StreamTopicTable streamTopicTable = StreamTopicTable.getInstance();
        streamTopicTable.addTable("testTopic", "testTable");
        streamTopicTable.addTable("testTopic", "testTable", 1, "col1");
        streamTopicTable.addTable("testTopic", "testTable", 2, "col2");
        streamTopicTable.addTable("testTopic", "testTable", 3, "col3");
        Variable col1 = new Variable("t.col1");
        Variable col2 = new Variable("t.col2");
        Variable col3 = new Variable("t.col3");
        Table testTable = new Table("kafka", "testTopic","testTable");
        Condition con = new Condition(col2, new Variable("A", true), "=");
        Conditions conditions = new Conditions();
        conditions.add(con);
        Subquery subquery = new Subquery(testTable, List.of(col1, col2, col3), conditions);
        kafkaStat.calcQueryStats(subquery);
        var stat = universalStat.getStat(subquery);
        assertNotNull(stat);
        assertTrue(stat.getValueDistribution().containsKey("A"));
    }

    @Test
    public void testKafkaStatWithALotOfSampleData() {
        // ToDo add more test!

    }
}
