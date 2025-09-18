/*
 * The MIT License
 *
 * Copyright 2019 mieslingert.
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
 * THE SOFTWARE.
 */
package de.mieslinger.myknxreader;

import java.net.InetAddress;
import java.net.NetworkInterface;
import java.util.concurrent.ConcurrentLinkedQueue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tuwien.auto.calimero.DetachEvent;
import tuwien.auto.calimero.IndividualAddress;
import tuwien.auto.calimero.KNXException;
import tuwien.auto.calimero.datapoint.Datapoint;
import tuwien.auto.calimero.datapoint.DatapointModel;
import tuwien.auto.calimero.datapoint.StateDP;
import tuwien.auto.calimero.link.KNXNetworkLink;
import tuwien.auto.calimero.link.KNXNetworkLinkIP;
import tuwien.auto.calimero.link.medium.KNXMediumSettings;
import static tuwien.auto.calimero.link.medium.KNXMediumSettings.MEDIUM_KNXIP;
import tuwien.auto.calimero.process.ProcessCommunicator;
import tuwien.auto.calimero.process.ProcessCommunicatorImpl;
import tuwien.auto.calimero.process.ProcessEvent;
import tuwien.auto.calimero.process.ProcessListener;

/**
 *
 * @author mieslingert
 */
public class GroupMonitorMulticast implements ProcessListener, Runnable {

    /**
     * Address of your KNXnet/IP server. Replace the host or IP address as
     * necessary.
     */
    private ConcurrentLinkedQueue<KNXEvent> queue;
    private DatapointModel<StateDP> datapoints;
    private final static Logger logger = LoggerFactory.getLogger(GroupMonitorTunnel.class);
    private KNXNetworkLink knxLink;
    private ProcessCommunicator pc;
    private NetworkInterface netIf;
    private InetAddress mcGroup;
    private KNXMediumSettings settings;

    private GroupMonitorMulticast() {

    }

    public GroupMonitorMulticast(String netIf, String indiviualAddress, ConcurrentLinkedQueue<KNXEvent> queue, DatapointModel<StateDP> datapoints) {
        try {
            this.queue = queue;
            this.datapoints = datapoints;
            this.netIf = NetworkInterface.getByName(netIf);
            this.mcGroup = InetAddress.getByName("224.0.23.12");
            IndividualAddress ia = new IndividualAddress(indiviualAddress);
            this.settings = KNXMediumSettings.create(MEDIUM_KNXIP, ia);

            logger.info("GroupMonitor as KNX/IP Multicast client with address " + indiviualAddress + " instantiated");
        } catch (Exception e) {
            logger.warn("netIf: " + netIf + " indiviualAddress " + indiviualAddress);
            System.exit(1);
        }
    }

    public void run() {

        logger.info("GroupMonitor begin run()");
        while (true) {
            try {

                knxLink = KNXNetworkLinkIP.newRoutingLink(netIf, mcGroup, settings);
                pc = new ProcessCommunicatorImpl(knxLink);
                pc.addProcessListener(this);

                while (knxLink.isOpen()) {
                    Thread.sleep(1000);
                }
                knxLink.close();
                logger.warn("knxLink not open anymore, exiting");
                System.exit(0);
            } catch (final KNXException | InterruptedException | RuntimeException e) {
                logger.warn("KNX Monitor Exception: ", e);
                System.exit(0);
            }
            logger.warn("restarting GroupMonitor by System.exit(0)");
            System.exit(0);
        }
    }

    @Override
    public void groupWrite(final ProcessEvent e) {
        trace(KNXEventEnum.groupWrite, e);
    }

    @Override
    public void groupReadRequest(final ProcessEvent e) {
        trace(KNXEventEnum.groupReadRequest, e);
    }

    @Override
    public void groupReadResponse(final ProcessEvent e) {
        trace(KNXEventEnum.groupReadResponse, e);
    }

    @Override
    public void detached(final DetachEvent e) {
        logger.warn("detached event, exiting");
        System.exit(0);
    }

    // Called on every group notification issued by a datapoint on the KNX network. It prints the service primitive,
    // KNX source and destination address, and Application Service Data Unit (ASDU) to System.out.
    private void trace(final KNXEventEnum evType, final ProcessEvent e) {
        try {
            Datapoint dp = datapoints.get(e.getDestination());
            if (dp != null) {
                queue.add(new KNXEvent(evType, e, datapoints));
            } else {
                logger.warn("Message from {} to {} missing in datapoint map, ignoring", e.getSourceAddr(), e.getDestination());
            }
        } catch (final Exception ex) {
            logger.warn("KNX Monitor: ", ex);
        }
    }
}
