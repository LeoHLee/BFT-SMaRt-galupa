package bftsmart.GALUPA.record;

import bftsmart.GALUPA.messages.QCMessage;

public interface SlotDAO extends AutoCloseable {

    /**
     * Init a new epoch to UNKNOWN state
     * @param consensus Consensus ID
     * @param epoch Epoch ID
     */
    public void initSlot(int consensus, int epoch) throws Exception;

    /**
     * Get a slot's state and value
     * @param consensus Consensus ID
     * @param epoch Epoch ID
     * @return The slot's state and value
     */
    SlotInfo getSlotInfo(int consensus, int epoch) throws Exception;

    /**
     * Get a slot's proof1
     * @param consensus Consensus ID
     * @param epoch Epoch ID
     * @return The slot's proof1
     */
    QCMessage getProof1(int consensus, int epoch) throws Exception;

    /**
     * Get a slot's proof2
     * @param consensus Consensus ID
     * @param epoch Epoch ID
     * @return The slot's proof2
     */
    QCMessage getProof2(int consensus, int epoch) throws Exception;

    /**
     * Update one record entry at given consensus and epoch
     *
     * @param consensus Consensus ID
     * @param epoch Epoch ID
     * @param state New state
     * @param value New value, can be null
     * @param proof1 A Quorum Certificate to prove the state
     * @param proof2 Another Quorum Certificate to prove the state
     */
    void update(int consensus, int epoch, LockState state, byte[] value, QCMessage proof1, QCMessage proof2) throws Exception;

}
