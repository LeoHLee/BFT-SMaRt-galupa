package bftsmart.GALUPA.messages;

import bftsmart.communication.SystemMessage;

public class SlashMessage extends SystemMessage {
    public QCMessage qc1;
    public QCMessage qc2;

    public SlashMessage(QCMessage qc1, QCMessage qc2) {
        this.qc1 = qc1;
        this.qc2 = qc2;
    }
}
