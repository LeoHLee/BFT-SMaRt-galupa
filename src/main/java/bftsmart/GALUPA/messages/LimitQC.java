package bftsmart.GALUPA.messages;

import bftsmart.consensus.TimestampValuePair;
import bftsmart.tom.leaderchange.CollectData;

import java.io.IOException;
import java.io.ObjectInput;
import java.io.ObjectOutput;
import java.security.SignedObject;
import java.util.HashSet;

public class LimitQC extends QCMessage {
    private int cid;
    private int eFrom;
    private int eTo;
    private byte[] value;
    private HashSet<SignedObject> ccInputs;

    public LimitQC() {}

    public LimitQC(HashSet<SignedObject> ccInputs, int cid) {
        this.ccInputs = ccInputs;
        this.cid = cid;
        init();
    }

    private void init() {
        TimestampValuePair highest = new TimestampValuePair(0,new byte[0]);
        for(SignedObject ccInput : ccInputs) {
            CollectData collectData;
            try {
                collectData = (CollectData) ccInput.getObject();
            } catch (Exception e) {
                continue;
            }
            if (collectData.getCid() != cid) {
                continue;
            }
            TimestampValuePair tv = collectData.getQuorumWrites();
            eTo = collectData.getEts();
            if (tv.getTimestamp() > highest.getTimestamp()) {
                highest = tv;
            }
        }
        this.eFrom = highest.getTimestamp();
        this.value = highest.getValue();
    }

    @Override
    public void readExternal(ObjectInput in) throws IOException, ClassNotFoundException {
        super.readExternal(in);
        ccInputs = (HashSet<SignedObject>) in.readObject();
        cid = in.readInt();
        init();
    }

    @Override
    public void writeExternal(ObjectOutput out) throws IOException {
        super.writeExternal(out);
        out.writeObject(ccInputs);
        out.writeInt(cid);
    }

    public int getCid() {
        return cid;
    }

    public int getEFrom() {
        return eFrom;
    }

    public int getETo() {
        return eTo;
    }

    public byte[] getValue() {
        return value;
    }

    public HashSet<SignedObject> getProof() {
        return ccInputs;
    }
}