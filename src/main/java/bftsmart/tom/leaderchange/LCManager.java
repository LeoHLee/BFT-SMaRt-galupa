/**
Copyright (c) 2007-2013 Alysson Bessani, Eduardo Alchieri, Paulo Sousa, and the authors indicated in the @author tags

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/
package bftsmart.tom.leaderchange;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectOutputStream;
import java.security.MessageDigest;
import java.security.PublicKey;
import java.security.SignedObject;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Set;

import bftsmart.consensus.messages.MessageFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import bftsmart.consensus.TimestampValuePair;
import bftsmart.consensus.messages.ConsensusMessage;
import bftsmart.reconfiguration.ServerViewController;
import bftsmart.tom.core.TOMLayer;
import bftsmart.tom.core.messages.TOMMessage;
import bftsmart.tom.util.TOMUtil;

/**
 *
 * This class implements a manager of information related to the leader change protocol
 * It also implements some predicates and methods necessary for the protocol in accordance
 * to Cachin's 'Yet Another Visit to Paxos' (April 2011).
 * 
 * @author Joao Sousa
 */
public class LCManager {

    private Logger logger = LoggerFactory.getLogger(this.getClass());
    
    //timestamp info
    private int lastreg;
    private int nextreg;

    //requests that timed out
    private List<TOMMessage> currentRequestTimedOut = null;

    //requests received in STOP messages
    private List<TOMMessage> requestsFromSTOP = null;
    
    //data structures for info in stop, sync and catch-up messages
    private HashMap<Integer,HashSet<Integer>> stops;
    private HashMap<Integer,HashSet<CertifiedDecision>> lastCIDs;
    private HashMap<Integer,HashSet<SignedObject>> collects;
    private HashMap<Integer, HashSet<HashSet<ConsensusMessage>>> quorumWriteProofs;

    //stuff from the TOM layer that this object needs
    private ServerViewController SVController;
    private MessageDigest md;
    private TOMLayer tomLayer;
    
    private int currentLeader;
    //private Cipher cipher;
    
    /**
     * Constructor
     *
     * @param tomLayer The TOM layer
     * @param SVController The reconfiguration manager from TOM layer
     * @param md The message digest engine from TOM layer
     */
    public LCManager(TOMLayer tomLayer,ServerViewController SVController, MessageDigest md) {
        this.tomLayer = tomLayer;
        this.lastreg = 0;
        this.nextreg = 0;
        this.currentLeader = 0;

        this.stops = new HashMap<>();
        this.lastCIDs = new HashMap<>();
        this.collects = new HashMap<>();
        this.quorumWriteProofs = new HashMap<>();

        this.SVController = SVController;
        this.md = md;

    }
    
    /**
     * Deterministically elects a new leader, based current leader and membership
     * 
     * @return The new leader
     */
    public int getNewLeader() {

        int[] proc = SVController.getCurrentViewProcesses();
        int minProc = proc[0];
        int maxProc = proc[0];
                    
        for (int p : proc) {
            if (p < minProc) minProc = p;
            if (p > maxProc) maxProc = p;
        }
 
        
        do {
            currentLeader++;
            if (currentLeader > maxProc) {

                currentLeader = minProc;    
            }
        } while(!SVController.isCurrentViewMember(currentLeader));
        
        return currentLeader;
    }
    
    /**
     * Informs the object of who is the current leader
     * @param leader The current leader
     */
    public void setNewLeader(int leader) {
        currentLeader = leader;
    }
    
    /**
     * This is meant to keep track of timed out requests in this replica
     *
     * @param currentRequestTimedOut Timed out requests in this replica
     */
    public void setCurrentRequestTimedOut(List<TOMMessage> currentRequestTimedOut) {
        this.currentRequestTimedOut = currentRequestTimedOut;
    }

    /**
     * Get the timed out requests in this replica
     * @return timed out requests in this replica
     */
    public List<TOMMessage> getCurrentRequestTimedOut() {
        return currentRequestTimedOut;
    }
    
    /**
     * Discard timed out requests in this replica
     */
    public void clearCurrentRequestTimedOut() {
        if (currentRequestTimedOut != null) currentRequestTimedOut.clear();
        currentRequestTimedOut = null;
    }

    /**
     * This is meant to keep track of requests received in STOP messages
     *
     * @param requestsFromSTOP Requests received in a STOP message
     */
    public void addRequestsFromSTOP(TOMMessage[] requestsFromSTOP) {
        if (this.requestsFromSTOP == null)
            this.requestsFromSTOP = new LinkedList<>();
        
        for (TOMMessage m : requestsFromSTOP)
            this.requestsFromSTOP.add(m);
    }

    /**
     * Get the requests received in STOP messages
     * @return requests received in STOP messages
     */
    public List<TOMMessage> getRequestsFromSTOP() {
        return requestsFromSTOP;
    }
    
    /**
     * Discard requests received in STOP messages
     */    
    public void clearRequestsFromSTOP() {
        if (requestsFromSTOP != null) requestsFromSTOP.clear();
        requestsFromSTOP = null;
    }
    
    
    /**
     * Set the previous regency
     * @param lastreg current regency
     */
    public void setLastReg(int lastreg) {
        this.lastreg = lastreg;
    }

    /**
     * The current regency
     * @return current regency
     */
    public int getLastReg() {
        return lastreg;
    }

    /**
     * Set the next regency
     * @param nextreg next regency
     */
    public void setNextReg(int nextreg) {
        this.nextreg = nextreg;
    }

    /**
     * The next regency
     * @return next regency
     */
    public int getNextReg() {
        return nextreg;
    }

    /**
     * Keep information about an incoming STOP message
     * @param regency the next regency
     * @param pid the process that sent the message
     */
    public void addStop(int regency, int pid) {
        HashSet<Integer> pids = stops.get(regency);
        if (pids == null) pids = new HashSet<Integer>();
        pids.add(pid);
        stops.put(regency, pids);
    }

    /**
     * Discard information about STOP messages up to specified regency
     * @param regency timestamp up to which to discard messages
     */
    public void removeStops(int regency) {
        Integer[] keys = new Integer[stops.keySet().size()];
        stops.keySet().toArray(keys);

        for (int i = 0 ; i < keys.length; i++) {
            if (keys[i] <= regency) stops.remove(keys[i]);
        }
    }

    /**
     * Get the quantity of stored STOP information
     * @param regency Regency to be considered
     * @return quantity of stored STOP information for given timestamp
     */
    public int getStopsSize(int regency) {
        HashSet<Integer> pids = stops.get(regency);
        return pids == null ? 0 : pids.size();
    }

    /**
     * Keep last CID from an incoming SYNC message
     * @param regency the current regency
     * @param lastCID the last CID data
     */
    public void addLastCID(int regency, CertifiedDecision lastCID) {

        HashSet<CertifiedDecision> last = lastCIDs.get(regency);
        if (last == null) last = new HashSet<CertifiedDecision>();
        last.add(lastCID);
        lastCIDs.put(regency, last);
    }

    /**
     * Discard last CID information up to the specified regency
     * @param regency Regency up to which to discard information
     */
    public void removeLastCIDs(int regency) {
        Integer[] keys = new Integer[lastCIDs.keySet().size()];
        lastCIDs.keySet().toArray(keys);

        for (int i = 0; i < keys.length; i++) {
            if (keys[i] <= regency) lastCIDs.remove(keys[i]);
        }
    }

    /**
     * Get the quantity of stored last CID information
     * @param regency regency to be considered
     * @return quantity of stored last CID  information for given regency
     */
    public int getLastCIDsSize(int regency) {
        HashSet<CertifiedDecision> last = lastCIDs.get(regency);
        return last == null ? 0 : last.size();
    }

    /**
     * Get the set of last CIDs related to a regency
     * @param regency Regency for the last CID info
     * @return a set of last CID data
     */
    public HashSet<CertifiedDecision> getLastCIDs(int regency) {
        return lastCIDs.get(regency);
    }

    /**
     * Defines the set of last CIDs related to a regency
     * @param regency Regency for the last CID info
     * @param lasts a set of last CID data
     */
    public void setLastCIDs(int regency, HashSet<CertifiedDecision> lasts) {

        lastCIDs.put(regency, lasts);
    }

    /**
     * Keep collect from an incoming SYNC message
     * @param regency the current regency
     * @param signedCollect the signed collect data
     * @param quorumWriteProof a quorum of WRITE messages proving collect.quorumWrites
     */
    public void addCollect(int regency, SignedObject signedCollect, HashSet<ConsensusMessage> quorumWriteProof) {

        HashSet<SignedObject> c = collects.get(regency);
        if (c == null) c = new HashSet<SignedObject>();
        c.add(signedCollect);
        collects.put(regency, c);
        HashSet<HashSet<ConsensusMessage>> proofSet = quorumWriteProofs.get(regency);
        if (proofSet == null) proofSet = new HashSet<>();
        proofSet.add(quorumWriteProof);
        quorumWriteProofs.put(regency, proofSet);
    }
    
    /**
     * Discard collect information up to the given regency
     * @param regency Regency up to which to discard information
     */
    public void removeCollects(int regency) {

        Integer[] keys = new Integer[collects.keySet().size()];
        collects.keySet().toArray(keys);

        for (int i = 0; i < keys.length; i++) {
            if (keys[i] <= regency) {
                collects.remove(keys[i]);
                quorumWriteProofs.remove(keys[i]);
            }
        }
    }
    
    /**
     * Get the quantity of stored collect information
     * @param regency Regency to be considered
     * @return quantity of stored collect information for given regency
     */
    public int getCollectsSize(int regency) {

        HashSet<SignedObject> c = collects.get(regency);
        return c == null ? 0 : c.size();
    }

    /**
     * Get the set of collects related to a regency
     * @param regency Regency for collects
     * @return a set of collect data
     */
    public HashSet<SignedObject> getCollects(int regency) {
        return collects.get(regency);
    }

    /**
     * Defines the set of collects related to a regency
     * @param regency Regency for the last CID info
     * @param colls a set of collect data
     */
    public void setCollects(int regency, HashSet<SignedObject> colls) {

        collects.put(regency, colls);
    }

    /**
     * Verify if the quorum writes are valid
     * @param quorumWrites timestamp and value of the quorum written proposal
     * @param cid Consensus ID of the quorum written proposal
     * @param proof a quorum of WRITE messages
     * @return true if the WRITE messages are for the given proposal,
     *         and are well-signed
     */
    public boolean verifyQuorumWrites(TimestampValuePair quorumWrites, int cid, HashSet<ConsensusMessage> proof) {
        if (!SVController.getStaticConf().isBFT()) {
            return true;
        }
        if (quorumWrites.getTimestamp() == 0) {
            return true;
        }
        int ts = quorumWrites.getTimestamp();
        byte[] value = quorumWrites.getValue();
        byte[] hashedValue = tomLayer.computeHash(value);
        HashSet<Integer> replicaID_already_counted = new HashSet<>();
        for (ConsensusMessage msg : proof) {
            ConsensusMessage unsigned = new ConsensusMessage(MessageFactory.WRITE, cid,
                    ts, msg.getSender(), hashedValue);
            ByteArrayOutputStream bOut = new ByteArrayOutputStream(248);
            try {
                new ObjectOutputStream(bOut).writeObject(unsigned);
            } catch (IOException ex) {
                logger.error("LCManager.verifyQuorumWrites: Could not serialize message", ex);
                return false;
            }

            byte[] data = bOut.toByteArray();
            byte[] signature = (byte[]) msg.getProof();
            PublicKey pubKey = SVController.getStaticConf().getPublicKey(msg.getSender());
            boolean validSignature = TOMUtil.verifySignature(pubKey, data, signature);
            if (!validSignature) {
                logger.warn("LCManager.verifyQuorumWrites:  Signature is invalid!");
                return false;
            }
            replicaID_already_counted.add(msg.getSender());
        }

        if (replicaID_already_counted.size() > SVController.getQuorum()) {
            return true;
        } else {
            logger.warn("LCManager.verifyQuorumWrites:  Quorum not reached!");
            return false;
        }
    }

    /**
     * Called by leader to find a quorum of WRITES with the highest regency in a given consensus
     * @param regency The regency to change into
     * @param currentCID The CID of the current consensus
     * @return a quorum of WRITES with the highest regency
     */
    public HashSet<ConsensusMessage> getHighestProof(int regency, int currentCID) {
        HashSet<HashSet<ConsensusMessage>> proofSet = quorumWriteProofs.get(regency);
        int maxEpoch = 0;
        HashSet<ConsensusMessage> highestProof = new HashSet<>();
        for (HashSet<ConsensusMessage> proof : proofSet) {
            int epoch = 0;
            for (ConsensusMessage msg : proof) {
                if(msg.getNumber() != currentCID) {
                    break;
                }
                epoch = msg.getEpoch();
                break;
            }
            if (epoch > maxEpoch) {
                maxEpoch = epoch;
                highestProof = proof;
            }
        }
        return highestProof;
    }

    /**
     * The all-important predicate "sound". This method must receive a set of collects that were
     * filtered using the method selectCollects()
     *
     * @param collects The collect data to which to apply the predicate.
     * @param cid Current consensus.
     * @param highestProof A quorum of WRITEs that proves the quorumWrites with highest timestamp
     * @return See Cachin's 'Yet Another Visit to Paxos' (April 2011), page 11
     * 
     * In addition, see pages 252 and 253 from "Introduction to Reliable and Secure Distributed Programming"
     */
    public boolean sound(HashSet<CollectData> collects, int cid, HashSet<ConsensusMessage> highestProof) {

        logger.debug("No timestamp/value pair passed on the BIND predicate");

        TimestampValuePair quorumHighest = getQuorumHighest(collects);
        if (quorumHighest != null && quorumHighest.getTimestamp() > 0 &&
                verifyQuorumWrites(quorumHighest, cid, highestProof)) {
            return true;
        }

        boolean unbound = unbound(collects);
        
        if (unbound) {
            logger.debug("Predicate UNBOUND is true for N-F replicas");
            logger.debug("Predicate SOUND is true for the for context collected from N-F replicas");
        }

        return unbound;
    }

    /**
     * Return the quorumWrites pair with the highest timestamp among collect data
     * @param collects Set of collects from which to determine the value
     * @return The timestamp value pair with the highest timestamp
     */
    public TimestampValuePair getQuorumHighest(HashSet<CollectData> collects) {

        if (collects == null) return null;

        TimestampValuePair highest = new TimestampValuePair(0, new byte[0]);
        for (CollectData c : collects) {
            if (c.getQuorumWrites().getTimestamp() > highest.getTimestamp()) {
                highest = c.getQuorumWrites();
            }
        }

        int count = 0;

        for (CollectData c : collects) {
            if (c.getQuorumWrites().getTimestamp() < highest.getTimestamp()) {
                count++;
            }
            if (c.getQuorumWrites().getTimestamp() == highest.getTimestamp() &&
                    Arrays.equals(c.getQuorumWrites().getValue(), highest.getValue())) {
                count++;
            }
        }

        if (count > SVController.getQuorum()) {
            return highest;
        } else {
            return null;
        }
    }

    /**
     * The predicate "unbound". This method must receive a set of collects that were
     * filtered using the method selectCollects()
     *
     * @param collects the collect data to which to apply the predicate.
     * @return See Cachin's 'Yet Another Visit to Paxos' (April 2011), page 11
     * 
     * In addition, see page 253 from "Introduction to Reliable and Secure Distributed Programming"
     */
    public boolean unbound(HashSet<CollectData> collects) {

        if (collects == null) return false;

        boolean unbound = false;
        int count = 0;

        if (collects.size() >= (SVController.getCurrentViewN() - SVController.getCurrentViewF())) {


            for (CollectData c : collects) {

                if (c.getQuorumWrites().getTimestamp() == 0) count++;
            }
        }
        else return false;

        if(SVController.getStaticConf().isBFT()) {
            unbound = count > ((SVController.getCurrentViewN() + SVController.getCurrentViewF()) / 2);
        }
        else {
        	unbound = count > ((SVController.getCurrentViewN()) / 2);
        }
        return unbound;
        
    }

    /**
     * Fetches a set of correctly signed and normalized collect data structures
     * @param regency the regency from which the collects were stored
     * @param cid the CID to which to normalize the collects
     * @return a set of correctly signed and normalized collect data structures
     */
    public HashSet<CollectData> selectCollects(int regency, int cid) {

        HashSet<SignedObject> c = collects.get(regency);

        if (c == null) return null;

        return normalizeCollects(getSignedCollects(c), cid, regency);
        
    }

    /**
     * Fetches a set of correctly signed and normalized collect data structures from the
     * specified original set of collects
     * @param signedObjects original set of signed collects
     * @param cid the CID to which to normalize the collects
     * @return a set of correctly signed and normalized collect data structures
     */
    public HashSet<CollectData> selectCollects(HashSet<SignedObject> signedObjects, int cid, int regency) {

        if (signedObjects == null) return null;

        return normalizeCollects(getSignedCollects(signedObjects), cid, regency);

    }

    // Filters the correctly signed collects
    private HashSet<CollectData> getSignedCollects(HashSet<SignedObject> signedCollects) {

        HashSet<CollectData> colls = new HashSet<CollectData>();
        HashSet<Integer> currentViewMembers = new HashSet<>();
        for (int processId : SVController.getCurrentViewAcceptors()) {
            currentViewMembers.add(processId);
        }

        for (SignedObject so : signedCollects) {

            CollectData c;
            try {
                c = (CollectData) so.getObject();
                int sender = c.getPid();
                if (currentViewMembers.contains(sender) && tomLayer.verifySignature(so, sender)) {
                    colls.add(c);
                }
            } catch (IOException | ClassNotFoundException ex) {
                logger.error("Error processing collect data", ex);
            }
        }

        return colls;

    }

    // Normalizes the set of collects. A set of collects is considered normalized if or when
    // all collects are related to the same CID. This is important because not all replicas
    // may be executing the same CID when there is a leader change
    private HashSet<CollectData> normalizeCollects(HashSet<CollectData> collects, int cid, int regency) {

        HashSet<CollectData> result = new HashSet<CollectData>();

        // if there are collects referring to other consensus instances, lets assume that they are still at timestamp zero of the consensus we want
        for (CollectData c : collects) {

            if (c.getCid() == cid) {
                if (c.getEts() == regency) {
                    result.add(c);
                }
            }
            else {
                result.add(new CollectData(c.getPid(), cid, regency, new TimestampValuePair(0, new byte[0])));
            }

        }

        return result;

    }

    /**
     * Gets the highest valid last CID related to the given timestamp
     * @param ts the timestamp
     * @return -1 if there is no such CID, otherwise returns the highest valid last CID
     */
    public CertifiedDecision getHighestLastCID(int ts) {

        CertifiedDecision highest = new CertifiedDecision(-2, -2, null, null);

        HashSet<CertifiedDecision> lasts = lastCIDs.get(ts);

        if (lasts == null) return null;
       
        for (CertifiedDecision l : lasts) {

            //TODO: CHECK OF THE PROOF IS MISSING!!!!
            if (tomLayer.controller.getStaticConf().isBFT() && hasValidProof(l) && l.getCID() > highest.getCID()) 
                    highest = l;
            else if(l.getCID() > highest.getCID()){
                    highest = l;
             }
        }

        return highest;
    }
    
    // verifies is a proof associated with a decided value is valid
    public boolean hasValidProof(CertifiedDecision cDec) {
        
        if (cDec.getCID() == -1) return true; // If the last CID is -1 it means the replica
                                             // did not complete any consensus and cannot have
                                             // any proof
        
        byte[] hashedValue = md.digest(cDec.getDecision());
        Set<ConsensusMessage> ConsensusMessages = cDec.getConsMessages();
        int certificateCurrentView = (2*tomLayer.controller.getCurrentViewF()) + 1;
        int certificateLastView = -1;
        if (tomLayer.controller.getLastView() != null) certificateLastView = (2*tomLayer.controller.getLastView().getF()) + 1;
        int countValid = 0;
        PublicKey pubKey = null;
        
        HashSet<Integer> alreadyCounted = new HashSet<>(); //stores replica IDs that were already counted
            
        for (ConsensusMessage consMsg : ConsensusMessages) {
            
            ConsensusMessage cm = new ConsensusMessage(consMsg.getType(),consMsg.getNumber(),
                    consMsg.getEpoch(), consMsg.getSender(), consMsg.getValue());

            ByteArrayOutputStream bOut = new ByteArrayOutputStream(248);
            try {
                new ObjectOutputStream(bOut).writeObject(cm);
            } catch (IOException ex) {
                logger.error("Could not serialize message",ex);
            }

            byte[] data = bOut.toByteArray();

            if (consMsg.getProof() instanceof byte[]) { // certificate is made of signatures
                
                logger.debug("Proof made of Signatures");
                pubKey = SVController.getStaticConf().getPublicKey(consMsg.getSender());
                   
                byte[] signature = (byte[]) consMsg.getProof();
                            
                if (Arrays.equals(consMsg.getValue(), hashedValue) &&
                        TOMUtil.verifySignature(pubKey, data, signature) && !alreadyCounted.contains(consMsg.getSender())) {
                    
                    alreadyCounted.add(consMsg.getSender());
                    countValid++;
                } else {
                    logger.error("Invalid signature in message from " + consMsg.getSender());
                }
   
            } else {
                logger.debug("Proof message is not an instance of byte[].");
            }
        }
        
        // If proofs were made of signatures, use a certificate correspondent to last view
        // otherwise, use certificate for the current view
        // To understand why this is important, check the comments in Acceptor.computeWrite()
                
        if (certificateLastView != -1 && pubKey != null)
            logger.debug("Computing certificate based on previous view");
        
        //return countValid >= certificateCurrentView;
        boolean ret = countValid >=  (certificateLastView != -1 && pubKey != null ? certificateLastView : certificateCurrentView);
        logger.debug("Proof for CID {} is {} ({} valid messages, needed {})",
                cDec.getCID(), (ret ? "valid" : "invalid"), countValid, ( pubKey != null ? certificateLastView : certificateCurrentView));
        return ret;
    }

    /**
     * Returns the value of the specified last CID for a given regency
     * @param regency the related regency
     * @param cid the last CID
     * @return null if there is no such CID or is invalid, otherwise returns the value
     */
    public byte[] getLastCIDValue(int regency, int cid) {

        HashSet<CertifiedDecision> lasts = lastCIDs.get(regency);

        if (lasts == null) return null;

        byte[] result = null;

        for (CertifiedDecision l : lasts) {

            if (l.getCID() == cid) {

                //TODO: CHECK OF THE PROOF IS MISSING!!!!
                result = l.getDecision();
                break;
            }
        }

        return result;
    }
    
    /**
     * Gets the highest ETS associated with a
     * consensus ID from the given collects
     * 
     * @param cid The consensus ID
     * @param collects The collects from the other replicas
     * @return  The highest ETS
     */
    public int getETS(int cid, Set<CollectData> collects) {
        
        int ets = -1;
        int count = 0;
        
        for (CollectData c : collects) {
            
            if (c.getCid() == cid) {
                
                if (c.getEts() > ets) {
                    
                    ets = c.getEts();
                    count = 1;
                } else if (c.getEts() == ets) {
                    count++;
                }
                
            }
        }
        
        return (count > this.SVController.getCurrentViewF() ? ets : -1);
    }
}
