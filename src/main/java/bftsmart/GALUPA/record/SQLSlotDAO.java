package bftsmart.GALUPA.record;

import bftsmart.GALUPA.messages.QCMessage;

import java.sql.*;

public class SQLSlotDAO implements SlotDAO {
    protected final java.sql.Connection connection;

    public SQLSlotDAO(Connection connection) throws SQLException {
        this.connection = connection;
        createTable();
    }

    @Override
    public void close() throws Exception {
        connection.close();
    }

    private void createTable() throws SQLException {
        String sql = "CREATE TABLE IF NOT EXISTS records (\n"
                + " consensus integer NOT NULL,\n"
                + " epoch integer NOT NULL,\n"
                + " state integer NOT NULL,\n"
                + " value blob,\n"
                + " proof1 blob,\n"
                + " proof2 blob,\n"
                + " PRIMARY KEY (consensus, epoch)\n"
                + ");";

        try (Statement stmt = connection.createStatement()) {
            stmt.execute(sql);
        }
    }

    public void initSlot(int consensus, int epoch) throws Exception {

        String sql = "INSERT OR IGNORE INTO records(consensus, epoch, state) VALUES(?,?,?)";

        try (PreparedStatement preparedStatement = connection.prepareStatement(sql)) {
            preparedStatement.setInt(1, consensus);
            preparedStatement.setInt(2, epoch);
            preparedStatement.setInt(3, LockState.UNKNOWN.ordinal());
            preparedStatement.executeUpdate();
        }
    }

    @Override
    public SlotInfo getSlotInfo(int consensus, int epoch) throws Exception {
        initSlot(consensus, epoch);
        String sql = "SELECT state, value FROM records WHERE consensus = ? AND epoch = ?";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setInt(1, consensus);
            statement.setInt(2, epoch);
            ResultSet rs = statement.executeQuery();
            return new SlotInfo(
                    LockState.values()[rs.getInt("state")],
                    rs.getBytes("value")
            );
        }
    }

    @Override
    public QCMessage getProof1(int consensus, int epoch) throws Exception {
        String sql = "SELECT proof1 FROM records WHERE consensus = ? AND epoch = ?";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setInt(1, consensus);
            statement.setInt(2, epoch);
            ResultSet rs = statement.executeQuery();
            return (QCMessage) rs.getObject("proof1");
        }
    }

    @Override
    public QCMessage getProof2(int consensus, int epoch) throws Exception {
        String sql = "SELECT proof2 FROM records WHERE consensus = ? AND epoch = ?";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setInt(1, consensus);
            statement.setInt(2, epoch);
            ResultSet rs = statement.executeQuery();
            return (QCMessage) rs.getObject("proof2");
        }
    }

    @Override
    public void update(int consensus, int epoch, LockState state, byte[] value, QCMessage proof1, QCMessage proof2) throws Exception {
        String sql = "INSERT OR REPLACE INTO records(consensus, epoch, state, value, proof1, proof2) VALUES(?,?,?,?,?,?)";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setInt(1, consensus);
            statement.setInt(2, epoch);
            statement.setInt(3, state.ordinal());
            statement.setBytes(4, value);
            statement.setObject(5, proof1);
            statement.setObject(6, proof2);
            statement.executeUpdate();
        }
    }
}
