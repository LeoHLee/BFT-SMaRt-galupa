package bftsmart.GALUPA.record;

import java.sql.DriverManager;
import java.sql.SQLException;

public class SQLiteSlotDAO extends SQLSlotDAO {

    public SQLiteSlotDAO(String dbPath) throws SQLException {
        super(DriverManager.getConnection("jdbc:sqlite:" + dbPath));
    }

}
