package bftsmart.GALUPA.messages;

import bftsmart.consensus.messages.ConsensusMessage;

import java.io.IOException;
import java.io.ObjectInput;
import java.io.ObjectOutput;
import java.util.Set;

public class LockQC extends QCMessage {
    private int cid;
    private int epoch;
    private byte[] hashedValue;
    private Set<ConsensusMessage> accepts;

    public LockQC() {}

    public LockQC(Set<ConsensusMessage> accepts) {
        this.accepts = accepts;
        init();
    }

    void init() {
        for(ConsensusMessage cm : accepts) {
            cid = cm.getNumber();
            epoch = cm.getEpoch();
            hashedValue = cm.getValue();
            break;
        }
    }

    @Override
    public void readExternal(ObjectInput in) throws IOException, ClassNotFoundException {
        super.readExternal(in);
        accepts = (Set<ConsensusMessage>) in.readObject();
        init();
    }

    @Override
    public void writeExternal(ObjectOutput out) throws IOException {
        super.writeExternal(out);
        out.writeObject(accepts);
    }

    public int getCid() {
        return cid;
    }

    public int getEpoch() {
        return epoch;
    }

    public byte[] getHashedValue() {
        return hashedValue;
    }

    public Set<ConsensusMessage> getProof() {
        return accepts;
    }
}
