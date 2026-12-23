/*
 ************************************************************************
 *******************  CANADIAN ASTRONOMY DATA CENTRE  *******************
 **************  CENTRE CANADIEN DE DONNÉES ASTRONOMIQUES  **************
 *
 *  (c) 2026.                            (c) 2026.
 *  Government of Canada                 Gouvernement du Canada
 *  National Research Council            Conseil national de recherches
 *  Ottawa, Canada, K1A 0R6              Ottawa, Canada, K1A 0R6
 *  All rights reserved                  Tous droits réservés
 *
 *  NRC disclaims any warranties,        Le CNRC dénie toute garantie
 *  expressed, implied, or               énoncée, implicite ou légale,
 *  statutory, of any kind with          de quelque nature que ce
 *  respect to the software,             soit, concernant le logiciel,
 *  including without limitation         y compris sans restriction
 *  any warranty of merchantability      toute garantie de valeur
 *  or fitness for a particular          marchande ou de pertinence
 *  purpose. NRC shall not be            pour un usage particulier.
 *  liable in any event for any          Le CNRC ne pourra en aucun cas
 *  damages, whether direct or           être tenu responsable de tout
 *  indirect, special or general,        dommage, direct ou indirect,
 *  consequential or incidental,         particulier ou général,
 *  arising from the use of the          accessoire ou fortuit, résultant
 *  software.  Neither the name          de l'utilisation du logiciel. Ni
 *  of the National Research             le nom du Conseil National de
 *  Council of Canada nor the            Recherches du Canada ni les noms
 *  names of its contributors may        de ses  participants ne peuvent
 *  be used to endorse or promote        être utilisés pour approuver ou
 *  products derived from this           promouvoir les produits dérivés
 *  software without specific prior      de ce logiciel sans autorisation
 *  written permission.                  préalable et particulière
 *                                       par écrit.
 *
 *  This file is part of the             Ce fichier fait partie du projet
 *  OpenCADC project.                    OpenCADC.
 *
 *  OpenCADC is free software:           OpenCADC est un logiciel libre ;
 *  you can redistribute it and/or       vous pouvez le redistribuer ou le
 *  modify it under the terms of         modifier suivant les termes de
 *  the GNU Affero General Public        la “GNU Affero General Public
 *  License as published by the          License” telle que publiée
 *  Free Software Foundation,            par la Free Software Foundation
 *  either version 3 of the              : soit la version 3 de cette
 *  License, or (at your option)         licence, soit (à votre gré)
 *  any later version.                   toute version ultérieure.
 *
 *  OpenCADC is distributed in the       OpenCADC est distribué
 *  hope that it will be useful,         dans l’espoir qu’il vous
 *  but WITHOUT ANY WARRANTY;            sera utile, mais SANS AUCUNE
 *  without even the implied             GARANTIE : sans même la garantie
 *  warranty of MERCHANTABILITY          implicite de COMMERCIALISABILITÉ
 *  or FITNESS FOR A PARTICULAR          ni d’ADÉQUATION À UN OBJECTIF
 *  PURPOSE.  See the GNU Affero         PARTICULIER. Consultez la Licence
 *  General Public License for           Générale Publique GNU Affero
 *  more details.                        pour plus de détails.
 *
 *  You should have received             Vous devriez avoir reçu une
 *  a copy of the GNU Affero             copie de la Licence Générale
 *  General Public License along         Publique GNU Affero avec
 *  with OpenCADC.  If not, see          OpenCADC ; si ce n’est
 *  <http://www.gnu.org/licenses/>.      pas le cas, consultez :
 *                                       <http://www.gnu.org/licenses/>.
 *
 *  : 5 $
 *
 ************************************************************************
 */

package org.opencadc.conformance.vos;

import ca.nrc.cadc.auth.AuthMethod;
import ca.nrc.cadc.auth.RunnableAction;
import ca.nrc.cadc.auth.SSLUtil;
import ca.nrc.cadc.net.FileContent;
import ca.nrc.cadc.net.HttpGet;
import ca.nrc.cadc.net.HttpPost;
import ca.nrc.cadc.net.HttpUpload;
import ca.nrc.cadc.net.PreconditionFailedException;
import ca.nrc.cadc.reg.Standards;
import ca.nrc.cadc.reg.client.RegistryClient;
import ca.nrc.cadc.util.HexUtil;
import ca.nrc.cadc.uws.ExecutionPhase;
import ca.nrc.cadc.uws.Job;
import ca.nrc.cadc.uws.JobReader;
import ca.nrc.cadc.uws.Result;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.StringReader;
import java.io.StringWriter;
import java.net.MalformedURLException;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import javax.security.auth.Subject;
import org.apache.log4j.Logger;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Test;
import org.opencadc.gms.GroupURI;
import org.opencadc.vospace.ContainerNode;
import org.opencadc.vospace.DataNode;
import org.opencadc.vospace.LinkNode;
import org.opencadc.vospace.Node;
import org.opencadc.vospace.VOS;
import org.opencadc.vospace.VOSURI;
import org.opencadc.vospace.io.NodeReader;
import org.opencadc.vospace.transfer.Direction;
import org.opencadc.vospace.transfer.Protocol;
import org.opencadc.vospace.transfer.Transfer;
import org.opencadc.vospace.transfer.TransferParsingException;
import org.opencadc.vospace.transfer.TransferReader;
import org.opencadc.vospace.transfer.TransferWriter;

public class TransferTest extends VOSTest {
    private static final Logger log = Logger.getLogger(TransferTest.class);

    protected final URL transferServiceURL;
    protected Subject altSubject;
    protected GroupURI altGroup;
    protected boolean testCopy = false;
    protected boolean testThirdPartyTransfer = false;

    protected TransferTest(URI resourceID, File testCert) {
        super(resourceID, testCert);

        RegistryClient regClient = new RegistryClient();
        this.transferServiceURL = regClient.getServiceURL(resourceID, VOS.VOSPACE_TRANSFERS_20, AuthMethod.ANON);
        log.info(String.format("%s: %s", VOS.VOSPACE_TRANSFERS_20, transferServiceURL));
    }

    /**
     * Set a group and subject used by testDataNodePermission. if not set the test is disabled.
     *
     * @param altGroup group with member altCert.
     * @param altCert certificate for a user that is a member of altGroup.
     */
    protected void enableTestDataNodePermission(GroupURI altGroup, File altCert) {
        this.altGroup = altGroup;
        this.altSubject = SSLUtil.createSubject(altCert);
        log.debug(String.format("update - group: %s\n%s", altGroup.getURI(), altSubject));
    }

    @Test
    public void syncPushPullTest() {
        try {
            // Create a DataNode.
            String path = "sync-push-pull-node";
            URL nodeURL = getNodeURL(nodesServiceURL, path);
            VOSURI nodeURI = getVOSURI(path);
            log.debug("nodeURL: " + nodeURL);

            // Cleanup leftover node
            delete(nodeURL, false);

            verifyPushPull(nodeURI.getURI());

            // Delete the node
            delete(nodeURL, false);

        } catch (Exception e) {
            log.error("Unexpected error", e);
            Assert.fail("Unexpected error: " + e);
        }
    }

    private void verifyPushPull(URI testURI) throws Exception {
        // Create a push-to-vospace Transfer for the node
        Transfer pushTransfer = new Transfer(testURI, Direction.pushToVoSpace);
        pushTransfer.version = VOS.VOSPACE_21;
        pushTransfer.getProtocols().add(new Protocol(VOS.PROTOCOL_HTTPS_PUT)); // anon, preauth
        Protocol putWithCert = new Protocol(VOS.PROTOCOL_HTTPS_PUT);
        putWithCert.setSecurityMethod(Standards.SECURITY_METHOD_CERT);
        pushTransfer.getProtocols().add(putWithCert);

        // negotiate the transfer
        Transfer details = doTransfer(pushTransfer);
        Assert.assertEquals("expected transfer direction = " + Direction.pushToVoSpace,
                Direction.pushToVoSpace, details.getDirection());
        Assert.assertNotNull(details.getProtocols());
        log.info(pushTransfer.getDirection() + " results: " + details.getProtocols().size());
        URL putURL = null;
        for (Protocol p : details.getProtocols()) {
            String endpoint = p.getEndpoint();
            try {

                URL u = new URL(endpoint);
                if (putURL == null) {
                    putURL = u; // first
                }
            } catch (MalformedURLException e) {
                Assert.fail(String.format("invalid protocol endpoint: %s because %s", endpoint, e.getMessage()));
            }
        }
        Assert.assertNotNull(putURL);

        // put the bytes
        Random rnd = new Random();
        byte[] data = new byte[1024];
        long datalen = (long) data.length;
        rnd.nextBytes(data);
        MessageDigest md5 = MessageDigest.getInstance("MD5");
        md5.update(data);
        URI digestURI = URI.create("md5:" + HexUtil.toHex(md5.digest()));
        
        // attempt to put with checksum mismatches
        rnd.nextBytes(data);
        log.info("PUT: " + putURL + " " + digestURI);
        FileContent content = new FileContent(data, "application/octet-stream");
        HttpUpload put = new HttpUpload(content, putURL);
        put.setDigest(digestURI);
        put.run();
        log.info("put reject: " + put.getResponseCode() + " " + put.getThrowable() + " " + put.getDigest());
        Assert.assertEquals(412, put.getResponseCode());
        Assert.assertEquals(PreconditionFailedException.class, put.getThrowable().getClass());
        
        // now put data with correct checksum
        md5.reset();
        md5.update(data);
        digestURI = URI.create("md5:" + HexUtil.toHex(md5.digest()));
        content = new FileContent(data, "application/octet-stream");
        put = new HttpUpload(content, putURL);
        put.setDigest(digestURI);
        put.run();
        log.info("put accept: " + put.getResponseCode() + " " + put.getThrowable() + " " + put.getDigest());
        Assert.assertEquals(201, put.getResponseCode());
        Assert.assertNull(put.getThrowable());
        Assert.assertEquals(digestURI, put.getDigest());

        // Create a pull-from-vospace Transfer for the node
        Transfer pullTransfer = new Transfer(testURI, Direction.pullFromVoSpace);
        pullTransfer.version = VOS.VOSPACE_21;
        pullTransfer.getProtocols().add(new Protocol(VOS.PROTOCOL_HTTPS_GET)); // anon, preauth
        Protocol getWithCert = new Protocol(VOS.PROTOCOL_HTTPS_GET);
        getWithCert.setSecurityMethod(Standards.SECURITY_METHOD_CERT);
        pullTransfer.getProtocols().add(getWithCert);


        // Do the transfer
        details = doTransfer(pullTransfer);
        Assert.assertEquals("expected transfer direction = " + Direction.pullFromVoSpace,
                Direction.pullFromVoSpace, details.getDirection());
        Assert.assertNotNull(details.getProtocols());
        log.info(pullTransfer.getDirection() + " results: " + details.getProtocols().size());
        URL getURL = null;
        for (Protocol p : details.getProtocols()) {
            String endpoint = p.getEndpoint();
            log.info("GET endpoint: " + endpoint);
            try {
                URL u = new URL(endpoint);
                if (getURL == null) {
                    getURL = u; // first
                }
            } catch (MalformedURLException e) {
                Assert.fail(String.format("invalid protocol endpoint: %s because %s", endpoint, e.getMessage()));
            }
        }
        Assert.assertNotNull(getURL);

        // get the bytes
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        HttpGet get = new HttpGet(getURL, bos);
        get.run();
        log.info("get: " + get.getResponseCode() + " " + get.getContentType() + " " + get.getThrowable());
        Assert.assertEquals(200, get.getResponseCode());
        Assert.assertNull(get.getThrowable());
        Assert.assertEquals(content.getBytes().length, get.getContentLength());
        Assert.assertEquals(content.getContentType(), get.getContentType());
        byte[] actual = bos.toByteArray();
        Assert.assertArrayEquals(content.getBytes(), actual);
    }

    @Test
    public void syncPushPullViaDataLinkTest() {
        // C/D
        // L -> C/D
        // put to L
        // get from L
        try {
            // create ContainerNode
            final String cpath = "syncPushPullViaDataLinkTest";
            final URL conURL = getNodeURL(nodesServiceURL, cpath);
            final VOSURI conURI = getVOSURI(cpath);

            // create LinkNode -> DataNode
            final String linkPath = "transfer-data-link";
            final URL linkURL = getNodeURL(nodesServiceURL, linkPath);
            final VOSURI linkURI = getVOSURI(linkPath);

            // create a ContainerNode/DataNode
            final String path = cpath + "/data-node";
            final URL nodeURL = getNodeURL(nodesServiceURL, path);
            final VOSURI nodeURI = getVOSURI(path);

            // Cleanup leftover node
            log.info("nodeURL: " + nodeURL);
            delete(nodeURL, false);
            log.info("linkURL: " + linkURL);
            delete(linkURL, false);
            log.info("conURL: " + conURL);
            delete(conURL, false);

            // create
            final ContainerNode con = new ContainerNode(cpath);
            put(conURL, conURI, con);
            final DataNode data = new DataNode(path);
            put(nodeURL, nodeURI, data);
            final LinkNode link = new LinkNode(linkPath, nodeURI.getURI());
            put(linkURL, linkURI, link);

            final URI testURI = linkURI.getURI();
            log.info("link to data node: " + testURI);

            verifyPushPull(testURI);

            // cleanup
            delete(nodeURL, false);
            delete(linkURL, false);
            delete(conURL, false);

        } catch (Exception e) {
            log.error("Unexpected error", e);
            Assert.fail("Unexpected error: " + e);
        }
    }

    @Test
    public void syncPushPullViaContainerLinkTest() {
        // C/D
        // L -> C
        // put to L/D
        // get from L/D
        try {
            // create ContainerNode
            final String cpath = "transfer-container";
            final URL conURL = getNodeURL(nodesServiceURL, cpath);
            final VOSURI conURI = getVOSURI(cpath);

            // create LinkNode -> ContainerNode
            final String linkPath = "transfer-container-link";
            final URL linkURL = getNodeURL(nodesServiceURL, linkPath);
            final VOSURI linkURI = getVOSURI(linkPath);

            // create a ContainerNode/DataNode
            final String path = cpath + "/data-node";
            final URL nodeURL = getNodeURL(nodesServiceURL, path);
            final VOSURI nodeURI = getVOSURI(path);

            // Cleanup leftover node
            log.info("nodeURL: " + nodeURL);
            delete(nodeURL, false);
            log.info("linkURL: " + linkURL);
            delete(linkURL, false);
            log.info("conURL: " + conURL);
            delete(conURL, false);

            // create
            final ContainerNode con = new ContainerNode(cpath);
            put(conURL, conURI, con);
            final LinkNode link = new LinkNode(linkPath, conURI.getURI());
            put(linkURL, linkURI, link);

            final URI testURI = new URI(linkURI.getURI().toASCIIString() + "/" + nodeURI.getName());
            log.info("link to data node: " + testURI);

            verifyPushPull(testURI);

            // cleanup
            delete(nodeURL, false);
            delete(linkURL, false);
            delete(conURL, false);

        } catch (Exception e) {
            log.error("Unexpected error", e);
            Assert.fail("Unexpected error: " + e);
        }
    }

    /**
     * Enable asyncCopyTest. copyNode (internal transfer with keepBytes=true) is optional
     * so the test is disabled by default.
     */
    protected void enableTestCopy() {
        this.testCopy = true;
    }

    /**
     * Enable asyncThirdPartyTransferTest. pullToVoSpace and pushFromVoSpace are optional and
     * need a service configured to allow its own files endpoint as a remote endpoint (the test
     * moves data between two nodes of the same service through pre-authorized URLs), so the
     * test is disabled by default.
     */
    protected void enableTestThirdPartyTransfer() {
        this.testThirdPartyTransfer = true;
    }

    @Test
    public void asyncMoveTest() {
        try {
            // Source ContainerNode
            String sourceName = "move-source-node";
            URL sourceNodeURL = getNodeURL(nodesServiceURL, sourceName);
            final VOSURI sourceNodeURI = getVOSURI(sourceName);
            final ContainerNode sourceNode = new ContainerNode(sourceName);
            log.debug("source URL: " + sourceNodeURL);

            // Destination ContainerNode
            String destinationName = "move-destination-node";
            URL destinationNodeURL = getNodeURL(nodesServiceURL, destinationName);
            final VOSURI destinationNodeURI = getVOSURI(destinationName);
            final ContainerNode destinationNode = new ContainerNode(destinationName);
            log.debug("destination URL: " + destinationNodeURL);

            // Source child ContainerNode
            String childContainerName = "move-source-container-child-node";
            String childContainerPath = sourceName + "/" + childContainerName;
            URL childContainerNodeURL = getNodeURL(nodesServiceURL, childContainerPath);
            final VOSURI childContainerNodeURI = getVOSURI(childContainerPath);
            final ContainerNode childContainerNode = new ContainerNode(childContainerName);

            // Source child DataNode
            String childDataName1 = "move-source-data-child-node1";
            String childDataPath1 = sourceName + "/" + childDataName1;
            URL childDataNodeURL1 = getNodeURL(nodesServiceURL, childDataPath1);
            final VOSURI childDataNodeURI1 = getVOSURI(childDataPath1);
            final DataNode childDataNode1 = new DataNode(childDataName1);
            
            // other child DataNode
            String childDataName2 = "move-source-data-child-node2";
            String childDataPath2 = sourceName + "/" + childDataName2;
            URL childDataNodeURL2 = getNodeURL(nodesServiceURL, childDataPath2);
            final VOSURI childDataNodeURI2 = getVOSURI(childDataPath2);
            final DataNode childDataNode2 = new DataNode(childDataName2);
            
            // cleanup old source nodes
            delete(childContainerNodeURL, false);
            delete(childDataNodeURL1, false);
            delete(childDataNodeURL2, false);
            delete(sourceNodeURL, false);
            // possible old destination nodes
            delete(getNodeURL(nodesServiceURL, destinationName + "/" + childContainerPath), false);
            delete(getNodeURL(nodesServiceURL, destinationName + "/" + childDataPath1), false);
            delete(getNodeURL(nodesServiceURL, destinationName + "/" + childDataPath2), false);
            delete(getNodeURL(nodesServiceURL, destinationName + "/" + sourceName), false);
            delete(destinationNodeURL, false);

            // Put new nodes
            put(sourceNodeURL, sourceNodeURI, sourceNode);
            put(destinationNodeURL, destinationNodeURI, destinationNode);
            log.debug("source-container-child URL: " + childContainerNodeURL);
            put(childContainerNodeURL, childContainerNodeURI, childContainerNode);
            log.debug("source-data-child URL: " + childDataNodeURL1);
            put(childDataNodeURL1, childDataNodeURI1, childDataNode1);
            put(childDataNodeURL2, childDataNodeURI2, childDataNode2);

            // expectation:
            String destDataPath = destinationName + "/" + sourceName;
            final VOSURI destinationResult = getVOSURI(destDataPath);
            
            Job job = runMove(sourceNodeURI, destinationNodeURI);
            Assert.assertEquals(ExecutionPhase.COMPLETED, job.getExecutionPhase());
            List<Result> results = job.getResultsList();
            Assert.assertNotNull(results);
            Assert.assertEquals(1, results.size());
            Result r = results.get(0);
            Assert.assertEquals(destinationResult.getURI(), r.getURI());

            // Source node should not be found
            get(sourceNodeURL, 404, TEXT_CONTENT_TYPE);

            // Get the destination node
            NodeReader.NodeReaderResult result = get(destinationNodeURL, 200, XML_CONTENT_TYPE);
            List<Node> childNodes = ((ContainerNode) result.node).getNodes();
            Assert.assertEquals("expected single child node in destination node", 1, childNodes.size());
            Assert.assertTrue("expected source node as child node", childNodes.contains(sourceNode));

            // Get the moved source node
            result = get(new URL(destinationNodeURL + "/" + sourceName), 200, XML_CONTENT_TYPE);
            ContainerNode movedSourceNode = (ContainerNode) result.node;
            Assert.assertEquals("expected 3 child nodes in source node", 3, movedSourceNode.getNodes().size());
            Assert.assertTrue("expected child container node", movedSourceNode.getNodes().contains(childContainerNode));
            Assert.assertTrue("expected child data node", movedSourceNode.getNodes().contains(childDataNode1));
            Assert.assertTrue("expected child data node", movedSourceNode.getNodes().contains(childDataNode2));

            // try to overwrite a node with a move: childDataNode1 -> childDataNode2
            VOSURI cdn1 = getVOSURI(destinationName + "/" + sourceName + "/" + childDataName1);
            VOSURI cdn2 = getVOSURI(destinationName + "/" + sourceName + "/" + childDataName2);
            job = runMove(cdn1, cdn2);
            Assert.assertEquals(ExecutionPhase.ERROR, job.getExecutionPhase());
            Assert.assertNotNull(job.getErrorSummary());
            log.info("expected: " + job.getErrorSummary().getSummaryMessage());
            
            // Delete nodes
            delete(getNodeURL(nodesServiceURL, destinationName + "/" + childContainerPath));
            delete(getNodeURL(nodesServiceURL, destinationName + "/" + childDataPath1));
            delete(getNodeURL(nodesServiceURL, destinationName + "/" + childDataPath2));
            delete(getNodeURL(nodesServiceURL, destinationName + "/" + sourceName));
            delete(destinationNodeURL);

        } catch (Exception e) {
            log.error("Unexpected error", e);
            Assert.fail("Unexpected error: " + e);
        }
    }

    @Test
    public void testCircularMove() throws Exception {
        // move in a subdirectory should fail
        // testMove/dir cannot be moved to testMove/dir/sbudir

        // create a directory
        String parentName = "testMove";
        ContainerNode testNode = new ContainerNode(parentName);
        testNode.owner = authSubject;
        testNode.isPublic = false;

        final URL nodeURL = getNodeURL(nodesServiceURL, parentName);
        final VOSURI nodeURI = getVOSURI(parentName);

        String dirName = "dir";
        ContainerNode dirNode = new ContainerNode(dirName);
        dirNode.parent = testNode;
        String dirPath = parentName + "/" + dirName;
        final VOSURI dirURI = getVOSURI(dirPath);
        final URL dirURL = getNodeURL(nodesServiceURL, dirPath);

        String subDirName = "subdir";
        ContainerNode subDirNode = new ContainerNode(subDirName);
        subDirNode.parent = dirNode;
        String subDirPath = dirPath + "/" + subDirName;
        final VOSURI subDirURI = getVOSURI(subDirPath);
        final URL subDirURL = getNodeURL(nodesServiceURL, subDirPath);

        // cleanup
        delete(subDirURL, false);
        delete(dirURL, false);
        delete(nodeURL, false);

        // PUT the nodes
        log.info("putAction: " + nodeURI + " -> " + nodeURL);
        put(nodeURL, nodeURI, testNode);
        log.info("putAction: " + dirURI + " -> " + dirURL);
        put(dirURL, dirURI, dirNode);
        log.info("putAction: " + subDirURI + " -> " + subDirURL);
        put(subDirURL, subDirURI, subDirNode);

        Job job = runMove(dirURI, subDirURI);
        // This failure could leave orphaned nodes in the database
        Assert.assertEquals(ExecutionPhase.ERROR, job.getExecutionPhase());
        Assert.assertTrue(job.getErrorSummary().getSummaryMessage(), job.getErrorSummary().getSummaryMessage().contains(
                "Cannot move container node into its descendants"));

        delete(subDirURL);
        delete(dirURL);
        delete(nodeURL);
    }

    @Test
    public void asyncCopyTest() throws Exception {
        Assume.assumeTrue("asyncCopyTest not enabled, skipping", testCopy);

        // copy-source/ {copy-child-container/, copy-child-data}  ->  copy-destination/
        String sourceName = "copy-source-node";
        String destinationName = "copy-destination-node";
        String childContainerName = "copy-child-container";
        String childDataName = "copy-child-data";
        final URL sourceURL = getNodeURL(nodesServiceURL, sourceName);
        final URL destinationURL = getNodeURL(nodesServiceURL, destinationName);
        final VOSURI sourceURI = getVOSURI(sourceName);
        final VOSURI destinationURI = getVOSURI(destinationName);
        final VOSURI childContainerURI = getVOSURI(sourceName + "/" + childContainerName);
        final VOSURI childDataURI = getVOSURI(sourceName + "/" + childDataName);
        final byte[] data = "copyNode test data\n".getBytes(StandardCharsets.UTF_8);

        // cleanup: copies first, then sources
        for (String p : new String[] {
            destinationName + "/" + sourceName + "/" + childContainerName,
            destinationName + "/" + sourceName + "/" + childDataName,
            destinationName + "/" + sourceName,
            destinationName,
            sourceName + "/" + childContainerName,
            sourceName + "/" + childDataName,
            sourceName}) {
            delete(getNodeURL(nodesServiceURL, p), false);
        }

        put(sourceURL, sourceURI, new ContainerNode(sourceName));
        put(destinationURL, destinationURI, new ContainerNode(destinationName));
        put(getNodeURL(nodesServiceURL, sourceName + "/" + childContainerName), childContainerURI,
            new ContainerNode(childContainerName));
        upload(childDataURI, data);

        // copy the container into the destination container
        Job job = runCopy(sourceURI, destinationURI);
        Assert.assertEquals(ExecutionPhase.COMPLETED, job.getExecutionPhase());
        Assert.assertEquals(1, job.getResultsList().size());
        Assert.assertEquals(getVOSURI(destinationName + "/" + sourceName).getURI(), job.getResultsList().get(0).getURI());

        // the source is still there
        NodeReader.NodeReaderResult result = get(sourceURL, 200, XML_CONTENT_TYPE);
        Assert.assertEquals("source children", 2, ((ContainerNode) result.node).getNodes().size());

        // the copy has the same children and the same bytes
        result = get(getNodeURL(nodesServiceURL, destinationName + "/" + sourceName), 200, XML_CONTENT_TYPE);
        ContainerNode copy = (ContainerNode) result.node;
        Assert.assertEquals("copy children", 2, copy.getNodes().size());
        Assert.assertArrayEquals(data, download(getVOSURI(destinationName + "/" + sourceName + "/" + childDataName)));

        // copy again: the destination now exists
        job = runCopy(sourceURI, destinationURI);
        Assert.assertEquals(ExecutionPhase.ERROR, job.getExecutionPhase());
        log.info("expected: " + job.getErrorSummary().getSummaryMessage());

        // copy a container into its own descendant
        job = runCopy(sourceURI, childContainerURI);
        Assert.assertEquals(ExecutionPhase.ERROR, job.getExecutionPhase());
        Assert.assertTrue(job.getErrorSummary().getSummaryMessage(),
            job.getErrorSummary().getSummaryMessage().contains("Cannot copy container node into its descendants"));

        // copy a data node with a new name
        VOSURI renamedURI = getVOSURI(destinationName + "/" + childDataName + "-renamed");
        delete(getNodeURL(nodesServiceURL, destinationName + "/" + childDataName + "-renamed"), false);
        job = runCopy(childDataURI, renamedURI);
        Assert.assertEquals(ExecutionPhase.COMPLETED, job.getExecutionPhase());
        Assert.assertArrayEquals(data, download(renamedURI));

        delete(getNodeURL(nodesServiceURL, destinationName + "/" + childDataName + "-renamed"));
        delete(getNodeURL(nodesServiceURL, destinationName + "/" + sourceName + "/" + childContainerName));
        delete(getNodeURL(nodesServiceURL, destinationName + "/" + sourceName + "/" + childDataName));
        delete(getNodeURL(nodesServiceURL, destinationName + "/" + sourceName));
        delete(destinationURL);
        delete(getNodeURL(nodesServiceURL, sourceName + "/" + childContainerName));
        delete(getNodeURL(nodesServiceURL, sourceName + "/" + childDataName));
        delete(sourceURL);
    }

    @Test
    public void asyncThirdPartyTransferTest() throws Exception {
        Assume.assumeTrue("asyncThirdPartyTransferTest not enabled, skipping", testThirdPartyTransfer);

        String sourceName = "third-party-source";
        String pulledName = "third-party-pulled";
        String pushedName = "third-party-pushed";
        final VOSURI sourceURI = getVOSURI(sourceName);
        final VOSURI pulledURI = getVOSURI(pulledName);
        final VOSURI pushedURI = getVOSURI(pushedName);
        for (String p : new String[] {sourceName, pulledName, pushedName}) {
            delete(getNodeURL(nodesServiceURL, p), false);
        }
        final byte[] data = "third-party transfer test data\n".getBytes(StandardCharsets.UTF_8);
        upload(sourceURI, data);

        // pullToVoSpace: the service reads a pre-authorized URL of the source and creates pulledName
        URL sourceGetURL = getPreauthURL(sourceURI, Direction.pullFromVoSpace, VOS.PROTOCOL_HTTPS_GET);
        Transfer pullTo = new Transfer(pulledURI.getURI(), Direction.pullToVoSpace);
        pullTo.version = VOS.VOSPACE_21;
        pullTo.getProtocols().add(new Protocol(VOS.PROTOCOL_HTTPS_GET, sourceGetURL.toExternalForm(), null));
        Job job = runAsyncTransfer(pullTo);
        Assert.assertEquals(ExecutionPhase.COMPLETED, job.getExecutionPhase());
        Assert.assertEquals(pulledURI.getURI(), job.getResultsList().get(0).getURI());
        Assert.assertArrayEquals(data, download(pulledURI));

        // pushFromVoSpace: the service writes the source to a pre-authorized URL of pushedName
        URL pushedPutURL = getPreauthURL(pushedURI, Direction.pushToVoSpace, VOS.PROTOCOL_HTTPS_PUT);
        Transfer pushFrom = new Transfer(sourceURI.getURI(), Direction.pushFromVoSpace);
        pushFrom.version = VOS.VOSPACE_21;
        pushFrom.getProtocols().add(new Protocol(VOS.PROTOCOL_HTTPS_PUT, pushedPutURL.toExternalForm(), null));
        job = runAsyncTransfer(pushFrom);
        Assert.assertEquals(ExecutionPhase.COMPLETED, job.getExecutionPhase());
        Assert.assertArrayEquals(data, download(pushedURI));

        // a remote endpoint outside the service allow-list is refused
        Transfer denied = new Transfer(getVOSURI(pulledName + "-denied").getURI(), Direction.pullToVoSpace);
        denied.version = VOS.VOSPACE_21;
        denied.getProtocols().add(new Protocol(VOS.PROTOCOL_HTTPS_GET, "https://not-allowed.example.net/data", null));
        job = runAsyncTransfer(denied);
        Assert.assertEquals(ExecutionPhase.ERROR, job.getExecutionPhase());
        log.info("expected: " + job.getErrorSummary().getSummaryMessage());
        get(getNodeURL(nodesServiceURL, pulledName + "-denied"), 404, TEXT_CONTENT_TYPE); // node not created

        for (String p : new String[] {sourceName, pulledName, pushedName}) {
            delete(getNodeURL(nodesServiceURL, p));
        }
    }

    // negotiate a pre-authorized (anon) URL for a data node
    private URL getPreauthURL(VOSURI nodeURI, Direction direction, URI protocol) throws Exception {
        Transfer t = new Transfer(nodeURI.getURI(), direction);
        t.version = VOS.VOSPACE_21;
        t.getProtocols().add(new Protocol(protocol)); // anon: pre-authorized URL
        Transfer details = doTransfer(t);
        Assert.assertFalse("expected a pre-authorized " + direction.getValue() + " URL", details.getProtocols().isEmpty());
        return new URL(details.getProtocols().get(0).getEndpoint());
    }

    // write the bytes of a data node (created if necessary)
    private void upload(VOSURI nodeURI, byte[] data) throws Exception {
        URL putURL = getPreauthURL(nodeURI, Direction.pushToVoSpace, VOS.PROTOCOL_HTTPS_PUT);
        HttpUpload put = new HttpUpload(new ByteArrayInputStream(data), putURL);
        Subject.doAs(authSubject, new RunnableAction(put));
        Assert.assertNull("upload: " + put.getThrowable(), put.getThrowable());
    }

    // read the bytes of a data node
    private byte[] download(VOSURI nodeURI) throws Exception {
        URL getURL = getPreauthURL(nodeURI, Direction.pullFromVoSpace, VOS.PROTOCOL_HTTPS_GET);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        HttpGet get = new HttpGet(getURL, out);
        Subject.doAs(authSubject, new RunnableAction(get));
        Assert.assertNull("download: " + get.getThrowable(), get.getThrowable());
        return out.toByteArray();
    }

    /**
     * Test that a user can write to a data node after being given write permission.
     * <p>The authSubject user is the owner of the parent ContainerNode and child DataNode.
     * The altSubject user is a member of the altGroup group.
     * The altGroup by default does not have write access to the parent or child nodes.
     * The altGroup group is given write access to the child node, which should
     * allow the altSubject to write to the child node.
     * </p>
     */
    @Test
    public void testDataNodePermission() throws Exception {

        Assume.assumeTrue("testDataNodePermission not configured, skipping",
                altGroup != null && altSubject != null);

        try {
            // Parent ContainerNode
            String parentName = "transfer-data-node-permissions-parent";
            URL parentURL = getNodeURL(nodesServiceURL, parentName);
            ContainerNode parentNode = new ContainerNode(parentName);
            parentNode.owner = authSubject;
            parentNode.isPublic = false;
            log.debug("parentURL: " + parentURL);

            // Create a DataNode.
            String childName = "transfer-data-node-permissions-child";
            String childPath = parentName + "/" + childName;
            URL childURL = getNodeURL(nodesServiceURL, childPath);
            DataNode childNode = new DataNode(childName);
            childNode.owner = authSubject;
            childNode.isPublic = false;
            log.debug("childURL: " + childURL);

            // Cleanup leftover nodes
            delete(childURL, false);
            delete(parentURL, false);

            // PUT the nodes
            VOSURI parentURI = getVOSURI(parentName);
            VOSURI childURI = getVOSURI(childPath);
            put(parentURL, parentURI, parentNode);
            put(childURL, childURI, childNode);

            // give altGroup read access to the parent
            parentNode.getReadOnlyGroup().add(altGroup);
            post(parentURL, parentURI, parentNode);

            // user without permission should be able to read the child
            Transfer pullFrom = new Transfer(childURI.getURI(), Direction.pullFromVoSpace);
            pullFrom.version = VOS.VOSPACE_21;
            Protocol protocol = new Protocol(VOS.PROTOCOL_HTTPS_GET);
            protocol.setSecurityMethod(Standards.SECURITY_METHOD_CERT);
            pullFrom.getProtocols().add(protocol);

            TransferWriter transferWriter = new TransferWriter();
            StringWriter sw = new StringWriter();
            transferWriter.write(pullFrom, sw);
            log.debug("POST Transfer XML: " + sw);

            FileContent fileContent = new FileContent(sw.toString().getBytes(), VOSTest.XML_CONTENT_TYPE);
            HttpPost post = new HttpPost(synctransServiceURL, fileContent, false);
            Subject.doAs(altSubject, new RunnableAction(post));
            Assert.assertEquals("expected POST response code = 303",303, post.getResponseCode());
            Assert.assertNull("expected POST throwable == null", post.getThrowable());
            URL jobURL = post.getRedirectURL();
            log.debug("jobURL: " + jobURL);
            Assert.assertNotNull(jobURL);

            ByteArrayOutputStream out = new ByteArrayOutputStream();
            HttpGet get = new HttpGet(post.getRedirectURL(), out);
            log.debug("GET: " + post.getRedirectURL());
            Subject.doAs(altSubject, new RunnableAction(get));
            log.debug("GET responseCode: " + get.getResponseCode());
            Assert.assertEquals("expected GET response code = 200", 200, get.getResponseCode());
            Assert.assertNull("expected GET throwable == null", get.getThrowable());
            Assert.assertTrue("expected GET Content-Type starts with " + VOSTest.XML_CONTENT_TYPE,
                    get.getContentType().startsWith(VOSTest.XML_CONTENT_TYPE));

            log.debug("GET Transfer XML: " + out);
            TransferReader transferReader = new TransferReader();
            Transfer details = transferReader.read(out.toString(), "vos");

            // transfer endpoint should be null
            Assert.assertNull(details.getEndpoint());


            // user without permission should not be able to write to the child
            Transfer pushTo = new Transfer(childURI.getURI(), Direction.pushToVoSpace);
            pushTo.version = VOS.VOSPACE_21;
            protocol = new Protocol(VOS.PROTOCOL_HTTPS_PUT);
            protocol.setSecurityMethod(Standards.SECURITY_METHOD_CERT);
            pushTo.getProtocols().add(protocol);

            transferWriter = new TransferWriter();
            sw = new StringWriter();
            transferWriter.write(pushTo, sw);
            log.debug("POST Transfer XML: " + sw);

            fileContent = new FileContent(sw.toString().getBytes(), VOSTest.XML_CONTENT_TYPE);
            post = new HttpPost(synctransServiceURL, fileContent, false);
            Subject.doAs(altSubject, new RunnableAction(post));
            Assert.assertEquals("expected POST response code = 303",303, post.getResponseCode());
            Assert.assertNull("expected POST throwable == null", post.getThrowable());
            jobURL = post.getRedirectURL();
            log.debug("jobURL: " + jobURL);
            Assert.assertNotNull(jobURL);

            out = new ByteArrayOutputStream();
            get = new HttpGet(post.getRedirectURL(), out);
            log.debug("GET: " + post.getRedirectURL());
            Subject.doAs(altSubject, new RunnableAction(get));
            log.debug("GET responseCode: " + get.getResponseCode());
            Assert.assertEquals("expected GET response code = 200", 200, get.getResponseCode());
            Assert.assertNull("expected GET throwable == null", get.getThrowable());
            Assert.assertTrue("expected GET Content-Type starts with " + VOSTest.XML_CONTENT_TYPE,
                    get.getContentType().startsWith(VOSTest.XML_CONTENT_TYPE));

            log.debug("GET Transfer XML: " + out);
            transferReader = new TransferReader();
            details = transferReader.read(out.toString(), "vos");

            // transfer endpoint should be null
            Assert.assertNull(details.getEndpoint());

            // give write access to the child through the child readwrite group
            childNode.getReadWriteGroup().add(altGroup);
            post(childURL, childURI, childNode);

            fileContent = new FileContent(sw.toString().getBytes(), VOSTest.XML_CONTENT_TYPE);
            post = new HttpPost(synctransServiceURL, fileContent, false);
            Subject.doAs(altSubject, new RunnableAction(post));
            Assert.assertEquals("expected POST response code = 303",303, post.getResponseCode());
            Assert.assertNull("expected POST throwable == null", post.getThrowable());
            jobURL = post.getRedirectURL();
            log.debug("jobURL: " + jobURL);
            Assert.assertNotNull(jobURL);

            out = new ByteArrayOutputStream();
            get = new HttpGet(post.getRedirectURL(), out);
            log.debug("GET: " + post.getRedirectURL());
            Subject.doAs(altSubject, new RunnableAction(get));
            log.debug("GET responseCode: " + get.getResponseCode());
            Assert.assertEquals("expected GET response code = 200", 200, get.getResponseCode());
            Assert.assertNull("expected GET throwable == null", get.getThrowable());
            Assert.assertTrue("expected GET Content-Type starts with " + VOSTest.XML_CONTENT_TYPE,
                    get.getContentType().startsWith(VOSTest.XML_CONTENT_TYPE));

            log.debug("GET Transfer XML: " + out);
            transferReader = new TransferReader();
            details = transferReader.read(out.toString(), "vos");

            // transfer endpoint should not be null
            Assert.assertNotNull(details.getEndpoint());
            log.debug("PUT url: " + details.getEndpoint());

            // Cleanup leftover nodes
            delete(childURL, false);
            delete(parentURL, false);

        } catch (Exception e) {
            log.error("Unexpected error", e);
            Assert.fail("Unexpected error: " + e);
        }
    }

    private Job runMove(VOSURI sourceNodeURI, VOSURI destinationNodeURI) throws Exception {
        return runInternalTransfer(sourceNodeURI, destinationNodeURI, false);
    }

    private Job runCopy(VOSURI sourceNodeURI, VOSURI destinationNodeURI) throws Exception {
        return runInternalTransfer(sourceNodeURI, destinationNodeURI, true);
    }

    // move (keepBytes=false) or copy (keepBytes=true)
    private Job runInternalTransfer(VOSURI sourceNodeURI, VOSURI destinationNodeURI, boolean keepBytes) throws Exception {
        // Create a Transfer
        Transfer transfer = new Transfer(sourceNodeURI.getURI(), destinationNodeURI.getURI(), keepBytes);
        transfer.getProtocols().add(new Protocol(VOS.PROTOCOL_HTTP_GET));
        transfer.getProtocols().add(new Protocol(VOS.PROTOCOL_HTTPS_GET));
        return runAsyncTransfer(transfer);
    }

    /**
     * Create, run, and wait for an async transfer job.
     *
     * @param transfer the transfer to execute
     * @return the final job (COMPLETED or ERROR), or the last job state after 60 sec
     * @throws Exception if the job could not be created or read
     */
    protected Job runAsyncTransfer(Transfer transfer) throws Exception {
        // Write the Transfer document
        TransferWriter transferWriter = new TransferWriter();
        StringWriter sw = new StringWriter();
        transferWriter.write(transfer, sw);
        log.debug("transfer request XML: " + sw);

        // Post the transfer document
        FileContent fileContent = new FileContent(sw.toString().getBytes(), VOSTest.XML_CONTENT_TYPE);
        HttpPost post = new HttpPost(transferServiceURL, fileContent, false);
        Subject.doAs(authSubject, new RunnableAction(post));
        Assert.assertEquals("expected POST response code = 303",303, post.getResponseCode());
        Assert.assertNull("expected POST throwable == null", post.getThrowable());
        URL jobURL = post.getRedirectURL();
        log.debug("jobURL: " + jobURL);
        Assert.assertNotNull(jobURL);

        // Get the job
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        HttpGet get = new HttpGet(jobURL, out);
        log.debug("GET: " + post.getRedirectURL());
        Subject.doAs(authSubject, new RunnableAction(get));
        log.debug("GET responseCode: " + get.getResponseCode());
        Assert.assertEquals("expected GET response code = 200", 200, get.getResponseCode());
        Assert.assertNull("expected GET throwable == null", get.getThrowable());
        Assert.assertTrue("expected GET Content-Type starts with " + VOSTest.XML_CONTENT_TYPE,
                          get.getContentType().startsWith(VOSTest.XML_CONTENT_TYPE));

        // Read the job
        log.debug("job XML:\n" + out);
        JobReader reader = new JobReader();
        Job job = reader.read(new StringReader(out.toString()));
        Assert.assertEquals("Job pending", ExecutionPhase.PENDING, job.getExecutionPhase());

        // Run the job.
        Map<String, Object> parameters = new HashMap<>();
        parameters.put("PHASE", "RUN");
        URL jobPhaseURL = new URL(jobURL + "/phase");
        post = new HttpPost(jobPhaseURL, parameters, false);
        Subject.doAs(authSubject, new RunnableAction(post));
        Assert.assertEquals("expected POST response code = 303", 303, post.getResponseCode());

        // polling: WAIT will block for up to 6 sec or until phase change or if job is in
        // a terminal phase
        URL jobPoll = new URL(jobURL + "?WAIT=6");
        int count = 0;
        boolean done = false;
        while (!done && count < 10) { // max 10*6 = 60 sec polling
            out = new ByteArrayOutputStream();
            log.debug("poll: " + jobPoll);
            get = new HttpGet(jobPoll, out);
            Subject.doAs(authSubject, new RunnableAction(get));
            Assert.assertNull(get.getThrowable());
            job = reader.read(new StringReader(out.toString()));
            log.debug("current phase: " + job.getExecutionPhase());
            switch (job.getExecutionPhase()) {
                case QUEUED:
                case EXECUTING:
                    count++;
                    break;
                default:
                    done = true;
            }
        }

        // Check if the job completed
        out = new ByteArrayOutputStream();
        get = new HttpGet(jobURL, out);
        Subject.doAs(authSubject, new RunnableAction(get));
        return reader.read(new StringReader(out.toString()));
    }

    protected Transfer doTransfer(Transfer transfer) throws IOException, TransferParsingException {
        // Write a transfer document
        TransferWriter transferWriter = new TransferWriter();
        StringWriter sw = new StringWriter();
        transferWriter.write(transfer, sw);
        log.debug("POST Transfer XML: " + sw);

        // POST the transfer document
        FileContent fileContent = new FileContent(sw.toString().getBytes(), VOSTest.XML_CONTENT_TYPE);
        HttpPost post = new HttpPost(synctransServiceURL, fileContent, false);
        Subject.doAs(authSubject, new RunnableAction(post));
        Assert.assertEquals("expected POST response code = 303",303, post.getResponseCode());
        Assert.assertNull("expected POST throwable == null", post.getThrowable());

        // Get the updated transfer
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        HttpGet get = new HttpGet(post.getRedirectURL(), out);
        log.debug("GET: " + post.getRedirectURL());
        Subject.doAs(authSubject, new RunnableAction(get));
        log.debug("GET responseCode: " + get.getResponseCode());
        Assert.assertEquals("expected GET response code = 200", 200, get.getResponseCode());
        Assert.assertNull("expected GET throwable == null", get.getThrowable());
        Assert.assertTrue("expected GET Content-Type starts with " + VOSTest.XML_CONTENT_TYPE,
                get.getContentType().startsWith(VOSTest.XML_CONTENT_TYPE));

        // Read the transfer
        log.debug("GET Transfer XML: " + out);
        TransferReader transferReader = new TransferReader();
        return transferReader.read(out.toString(), "vos");
    }

}
