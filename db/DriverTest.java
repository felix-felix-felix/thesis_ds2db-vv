public class DriverTest {
    public static void main(String[] args) {
        try {
            Class.forName("org.apache.flink.table.jdbc.FlinkDriver");
            System.out.println("Driver loaded successfully");
        } catch (ClassNotFoundException e) {
            e.printStackTrace();
        }
    }
}

