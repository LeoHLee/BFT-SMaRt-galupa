package bftsmart.GALUPA.record;

public class SlotInfo {

    private final LockState state;
    private final byte[] value;

    // Constructor for basic info (without proofs)
    SlotInfo(LockState state, byte[] value) {
        this.state = state;
        this.value = value;
    }


    public LockState getState() {
        return state;
    }

    public byte[] getValue() {
        return value;
    }

    @Override
    public String toString() {
        return "RecordEntry{" +
                "state=" + state +
                '}';
    }
}
