package bftsmart.GALUPA;

import bftsmart.GALUPA.messages.LimitQC;
import bftsmart.GALUPA.messages.LockQC;
import bftsmart.GALUPA.messages.QCMessage;
import bftsmart.GALUPA.messages.SlashMessage;
import bftsmart.GALUPA.record.LockState;
import bftsmart.GALUPA.record.SlotDAO;
import bftsmart.GALUPA.record.SlotInfo;
import bftsmart.communication.ServerCommunicationSystem;
import bftsmart.consensus.messages.ConsensusMessage;
import bftsmart.consensus.messages.MessageFactory;
import bftsmart.reconfiguration.ServerViewController;
import bftsmart.tom.core.TOMLayer;
import bftsmart.tom.leaderchange.CollectData;
import bftsmart.tom.util.TOMUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.ObjectOutputStream;
import java.security.PublicKey;
import java.security.SecureRandom;
import java.security.SignedObject;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class SlashManager {
    private ServerViewController viewController;
    private ServerCommunicationSystem communication;
    private TOMLayer tomLayer;
    private SlotDAO slotDAO;
    private double p;
    private SecureRandom random = new SecureRandom();
    Logger logger = LoggerFactory.getLogger(SlashManager.class);
    private final ExecutorService executor = Executors.newSingleThreadExecutor();

    public SlashManager(ServerCommunicationSystem cs, SlotDAO slotDAO) {
        this.communication = cs;
        this.slotDAO = slotDAO;
    }

    public void setTOMLayer(TOMLayer tomLayer) {
        this.tomLayer = tomLayer;
        this.viewController = tomLayer.controller;
        this.p = viewController.getStaticConf().getGossipP();
    }

    public void initEpoch(int consensus, int epoch) {
        try {
            slotDAO.initSlot(consensus, epoch);
        } catch (Exception e) {
            logger.error("Slot DAO error", e);
        }
    }

    public void processQC(QCMessage qc) {
        executor.execute(() -> processQCInternal(qc));
    }
    private void processQCInternal(QCMessage qc)
    {
        // maybe using a background thread is better
        boolean updated = false;
        if (qc instanceof LimitQC) {
            LimitQC limitQC = (LimitQC) qc;
            if (!verifyLimitQC(limitQC)) {
                logger.warn("Invalid limit QC");
                return;
            }
            int cid = limitQC.getCid();
            byte[] valueHash = tomLayer.computeHash(limitQC.getValue());

            for (int e = limitQC.getEFrom(); e < limitQC.getETo(); e++) {
                try {
                    SlotInfo slotInfo = slotDAO.getSlotInfo(cid, e);
                    if (slotInfo.getState() == LockState.UNKNOWN) {
                        slotDAO.update(cid, e, LockState.LIMITED, valueHash, qc, null);
                        updated = true;
                    }
                    if (slotInfo.getState() == LockState.LIMITED && !Arrays.equals(valueHash, slotInfo.getValue())) {
                        QCMessage proof1 = slotDAO.getProof1(cid, e);
                        slotDAO.update(cid, e, LockState.PASS, valueHash, qc, proof1);
                        updated = true;
                    }
                    if (slotInfo.getState() == LockState.LOCKED && !Arrays.equals(valueHash, slotInfo.getValue())) {
                        QCMessage proof1 = slotDAO.getProof1(cid, e);
                        broadcastSlash(new SlashMessage(proof1, qc));
                    }
                } catch (Exception ex) {
                    logger.error("Slot DAO error", ex);
                }
            }
        }
        if (qc instanceof LockQC) {
            LockQC lockQC = (LockQC) qc;
            if (!verifyLockQC(lockQC)) {
                logger.warn("Invalid lock QC");
                return;
            }

            int cid = lockQC.getCid();
            int e = lockQC.getEpoch();
            byte[] valueHash = lockQC.getHashedValue();

            try {
                SlotInfo slotInfo = slotDAO.getSlotInfo(lockQC.getCid(), e);
                if (slotInfo.getState() == LockState.UNKNOWN) {
                    slotDAO.update(cid, e, LockState.LOCKED, valueHash, qc, null);
                    updated = true;
                }
                if (slotInfo.getState() == LockState.LIMITED && !Arrays.equals(valueHash, slotInfo.getValue())) {
                    QCMessage proof1 = slotDAO.getProof1(cid, e);
                    broadcastSlash(new SlashMessage(proof1, qc));
                }
                if (slotInfo.getState() == LockState.LOCKED && !Arrays.equals(valueHash, slotInfo.getValue())) {
                    QCMessage proof1 = slotDAO.getProof1(cid, e);
                    broadcastSlash(new SlashMessage(proof1, qc));
                }
                if (slotInfo.getState() == LockState.PASS) {
                    if (Arrays.equals(valueHash, slotInfo.getValue())) {
                        QCMessage proof2 = slotDAO.getProof2(cid, e);
                        broadcastSlash(new SlashMessage(proof2, qc));
                    } else {
                        QCMessage proof1 = slotDAO.getProof1(cid, e);
                        broadcastSlash(new SlashMessage(proof1, qc));
                    }
                }
            } catch (Exception ex) {
                logger.error("Slot DAO error", ex);
            }
        }
        if (updated) {
            gossip(qc);
        }
    }

    public void processSlash(SlashMessage slash) {
        logger.warn("Slash received, {} {}", slash.qc1, slash.qc2);
    }

    private void gossip(QCMessage msg) {
        ArrayList<Integer> selectedList = new ArrayList<>();

        for (int element : viewController.getCurrentViewOtherAcceptors()) {
            if (random.nextDouble() < p) {
                selectedList.add(element);
            }
        }

        int[] selectedArray = new int[selectedList.size()];
        for (int i = 0; i < selectedList.size(); i++) {
            selectedArray[i] = selectedList.get(i);
        }
        communication.send(selectedArray, msg);
    }

    private void broadcastSlash(SlashMessage slash) {
        communication.send(viewController.getCurrentViewOtherAcceptors(), slash);
    }

    private boolean verifyLimitQC(LimitQC limitQC) {
        try {
            HashSet<Integer> replicaID_already_counted = new HashSet<>();
            for (SignedObject signed : limitQC.getProof()) {
                CollectData c = (CollectData) signed.getObject();
                if (!tomLayer.verifySignature(signed, c.getPid())) {
                    continue;
                }
                if (c.getCid() < limitQC.getCid()) {
                    replicaID_already_counted.add(c.getPid());
                }
                if (c.getCid() == limitQC.getCid()) {
                    if (c.getEts() != limitQC.getETo()) {
                        continue;
                    }
                    if (c.getQuorumWrites().getTimestamp() < limitQC.getEFrom()) {
                        replicaID_already_counted.add(c.getPid());
                    }
                    if (c.getQuorumWrites().getTimestamp() == limitQC.getEFrom()) {
                        if (Arrays.equals(c.getQuorumWrites().getValue(), limitQC.getValue())) {
                            replicaID_already_counted.add(c.getPid());
                        }
                    }
                }
            }
            return (replicaID_already_counted.size() > viewController.getQuorum());
        } catch (Exception ex) {
            logger.error("Invalid limit QC", ex);
            return false;
        }
    }

    private boolean verifyLockQC(LockQC lockQC) {
        try {
            HashSet<Integer> replicaID_already_counted = new HashSet<>();
            for (ConsensusMessage accept: lockQC.getProof()) {
                ConsensusMessage unsigned = new ConsensusMessage(MessageFactory.ACCEPT, lockQC.getCid(),
                        lockQC.getEpoch(), accept.getSender(), lockQC.getHashedValue());
                ByteArrayOutputStream bOut = new ByteArrayOutputStream(248);
                new ObjectOutputStream(bOut).writeObject(unsigned);

                byte[] data = bOut.toByteArray();
                byte[] signature = (byte[]) accept.getProof();
                PublicKey publicKey = viewController.getStaticConf().getPublicKey(accept.getSender());
                if (TOMUtil.verifySignature(publicKey, data, signature)) {
                    replicaID_already_counted.add(accept.getSender());
                }
            }
            return replicaID_already_counted.size() > viewController.getQuorum();
        } catch (Exception ex) {
            logger.error("Invalid lock QC", ex);
            return false;
        }
    }
}
