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
*  $Revision: 5 $
*
************************************************************************
 */

package org.opencadc.vospace.server.transfers;

import ca.nrc.cadc.io.ByteLimitExceededException;
import ca.nrc.cadc.reg.Standards;
import ca.nrc.cadc.util.Log4jInit;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.security.AccessControlException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.log4j.Level;
import org.apache.log4j.Logger;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.opencadc.vospace.VOS;
import org.opencadc.vospace.transfer.Protocol;

/**
 * Tests for the endpoint selection, failover, and HTTP streaming used by
 * pullToVoSpace and pushFromVoSpace. The remote and local services are simulated
 * by an in-process HTTP server so the tests need no network access.
 *
 * <p>Server layout ({@code /allowed} is in the policy, {@code /denied} is not):
 * <pre>
 * GET /allowed/data            200 with DATA
 * GET /allowed/missing         404
 * GET /allowed/redirect        302 to /allowed/data
 * GET /allowed/redirect-out    302 to /denied/data
 * GET /allowed/loop            302 to itself
 * GET /denied/data             200 with DATA (must never be read)
 * PUT /allowed/sink/{name}     201, body stored in received
 * PUT /allowed/full            413 (destination quota exceeded)
 * </pre>
 */
public class ThirdPartyTransferActionTest {
    private static final Logger log = Logger.getLogger(ThirdPartyTransferActionTest.class);

    static {
        Log4jInit.setLevel("org.opencadc.vospace", Level.INFO);
    }

    private static final byte[] DATA = "third-party transfer test data\n".getBytes(StandardCharsets.UTF_8);
    private static final Set<URI> GET_PROTOCOLS = new HashSet<>(Arrays.asList(VOS.PROTOCOL_HTTP_GET, VOS.PROTOCOL_HTTPS_GET));

    private HttpServer server;
    private String base;
    private ThirdPartyTransferPolicy policy;
    private final Map<String, byte[]> received = new ConcurrentHashMap<>();
    private final Map<String, String> receivedContentType = new ConcurrentHashMap<>();
    private final AtomicInteger deniedReads = new AtomicInteger();

    @Before
    public void startServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", this::handle);
        server.start();
        base = "http://127.0.0.1:" + server.getAddress().getPort();
        policy = new ThirdPartyTransferPolicy(Collections.singletonList(base + "/allowed"));
        log.debug("test server: " + base);
    }

    @After
    public void stopServer() {
        server.stop(0);
    }

    private void handle(HttpExchange ex) throws IOException {
        String path = ex.getRequestURI().getPath();
        String method = ex.getRequestMethod();
        try {
            if ("GET".equals(method) && "/allowed/data".equals(path)) {
                ex.getResponseHeaders().add("Content-Type", "text/plain");
                send(ex, 200, DATA);
            } else if ("GET".equals(method) && "/denied/data".equals(path)) {
                deniedReads.incrementAndGet();
                send(ex, 200, DATA);
            } else if ("GET".equals(method) && "/allowed/redirect".equals(path)) {
                redirect(ex, base + "/allowed/data");
            } else if ("GET".equals(method) && "/allowed/redirect-out".equals(path)) {
                redirect(ex, base + "/denied/data");
            } else if ("GET".equals(method) && "/allowed/loop".equals(path)) {
                redirect(ex, base + "/allowed/loop");
            } else if ("PUT".equals(method) && path.startsWith("/allowed/sink/")) {
                received.put(path, readAll(ex.getRequestBody()));
                String ct = ex.getRequestHeaders().getFirst("Content-Type");
                if (ct != null) {
                    receivedContentType.put(path, ct);
                }
                send(ex, 201, new byte[0]);
            } else if ("PUT".equals(method) && "/allowed/full".equals(path)) {
                readAll(ex.getRequestBody());
                send(ex, 413, "quota exceeded".getBytes(StandardCharsets.UTF_8));
            } else {
                send(ex, 404, "not found".getBytes(StandardCharsets.UTF_8));
            }
        } finally {
            ex.close();
        }
    }

    private static void send(HttpExchange ex, int code, byte[] body) throws IOException {
        ex.sendResponseHeaders(code, body.length == 0 ? -1 : body.length);
        if (body.length > 0) {
            try (OutputStream os = ex.getResponseBody()) {
                os.write(body);
            }
        }
    }

    private static void redirect(HttpExchange ex, String location) throws IOException {
        ex.getResponseHeaders().add("Location", location);
        send(ex, 302, new byte[0]);
    }

    private static byte[] readAll(InputStream in) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buf = new byte[8192];
        int n;
        while ((n = in.read(buf)) != -1) {
            out.write(buf, 0, n);
        }
        return out.toByteArray();
    }

    private URL url(String path) throws Exception {
        return new URL(base + path);
    }

    private static Protocol protocol(URI uri, String endpoint) {
        return new Protocol(uri, endpoint, null);
    }

    @Test
    public void testGetRemoteEndpoints() throws Exception {
        List<Protocol> protocols = new ArrayList<>();
        protocols.add(protocol(VOS.PROTOCOL_HTTP_PUT, base + "/allowed/a"));     // wrong direction
        protocols.add(protocol(VOS.PROTOCOL_HTTP_GET, null));                     // no endpoint
        protocols.add(protocol(VOS.PROTOCOL_HTTP_GET, "not a url"));              // invalid URL
        Protocol withCert = protocol(VOS.PROTOCOL_HTTPS_GET, base + "/allowed/b");
        withCert.setSecurityMethod(Standards.SECURITY_METHOD_CERT);               // credentials are never forwarded
        protocols.add(withCert);
        protocols.add(protocol(VOS.PROTOCOL_HTTP_GET, base + "/denied/c"));       // not allowed
        protocols.add(protocol(VOS.PROTOCOL_HTTP_GET, base + "/allowed/d"));      // OK
        Protocol anon = protocol(VOS.PROTOCOL_HTTP_GET, base + "/allowed/e");
        anon.setSecurityMethod(Standards.SECURITY_METHOD_ANON);                   // explicit anon is OK
        protocols.add(anon);

        List<URL> actual = ThirdPartyTransferAction.getRemoteEndpoints(protocols, GET_PROTOCOLS, policy);
        Assert.assertEquals(Arrays.asList(url("/allowed/d"), url("/allowed/e")), actual); // request order kept
    }

    @Test
    public void testGetRemoteEndpointsNoneUsable() throws Exception {
        // no supported protocol at all: ProtocolNotSupported
        try {
            ThirdPartyTransferAction.getRemoteEndpoints(
                    Collections.singletonList(protocol(VOS.PROTOCOL_HTTP_PUT, base + "/allowed/a")), GET_PROTOCOLS, policy);
            Assert.fail("expected TransferException");
        } catch (TransferException expected) {
            Assert.assertTrue(expected.getMessage(), expected.getMessage().startsWith("ProtocolNotSupported"));
        }

        // supported protocols but every endpoint refused by the policy: PermissionDenied
        try {
            ThirdPartyTransferAction.getRemoteEndpoints(
                    Collections.singletonList(protocol(VOS.PROTOCOL_HTTP_GET, base + "/denied/a")), GET_PROTOCOLS, policy);
            Assert.fail("expected AccessControlException");
        } catch (AccessControlException expected) {
            log.debug("caught expected: " + expected);
        }
    }

    @Test
    public void testCopyBytesPull() throws Exception {
        // pullToVoSpace shape: remote source checked by the policy, local destination trusted
        ThirdPartyTransferAction.copyBytes(url("/allowed/data"), policy, url("/allowed/sink/pull"), null);
        Assert.assertArrayEquals(DATA, received.get("/allowed/sink/pull"));
        Assert.assertEquals("text/plain", receivedContentType.get("/allowed/sink/pull"));
    }

    @Test
    public void testCopyBytesPush() throws Exception {
        // pushFromVoSpace shape: local source trusted, remote destination checked by the policy
        ThirdPartyTransferAction.copyBytes(url("/allowed/data"), null, url("/allowed/sink/push"), policy);
        Assert.assertArrayEquals(DATA, received.get("/allowed/sink/push"));

        try {
            ThirdPartyTransferAction.copyBytes(url("/allowed/data"), null, url("/denied/sink"), policy);
            Assert.fail("expected AccessControlException");
        } catch (AccessControlException expected) {
            log.debug("caught expected: " + expected);
        }
    }

    @Test
    public void testRedirects() throws Exception {
        // a redirect to an allowed URL is followed
        ThirdPartyTransferAction.copyBytes(url("/allowed/redirect"), policy, url("/allowed/sink/redirect"), null);
        Assert.assertArrayEquals(DATA, received.get("/allowed/sink/redirect"));

        // a redirect out of the allow-list is refused before the target is contacted
        try {
            ThirdPartyTransferAction.copyBytes(url("/allowed/redirect-out"), policy, url("/allowed/sink/out"), null);
            Assert.fail("expected AccessControlException");
        } catch (AccessControlException expected) {
            log.debug("caught expected: " + expected);
        }
        Assert.assertEquals("denied URL must not be read", 0, deniedReads.get());
        Assert.assertNull(received.get("/allowed/sink/out"));

        // redirect loops stop at maxRedirects
        try {
            ThirdPartyTransferAction.copyBytes(url("/allowed/loop"), policy, url("/allowed/sink/loop"), null);
            Assert.fail("expected TransferException");
        } catch (TransferException expected) {
            Assert.assertTrue(expected.getMessage(), expected.getMessage().contains("too many redirects"));
        }

        // a local (trusted, null policy) source is never redirected
        try {
            ThirdPartyTransferAction.copyBytes(url("/allowed/redirect"), null, url("/allowed/sink/local"), null);
            Assert.fail("expected TransferException");
        } catch (TransferException expected) {
            log.debug("caught expected: " + expected);
        }
    }

    @Test
    public void testTryEachFailover() throws Exception {
        // first endpoint fails (404), second succeeds
        List<URL> remotes = Arrays.asList(url("/allowed/missing"), url("/allowed/data"));
        List<URL> tried = new ArrayList<>();
        ThirdPartyTransferAction.tryEach(remotes, remote -> {
            tried.add(remote);
            ThirdPartyTransferAction.copyBytes(remote, policy, url("/allowed/sink/failover"), null);
        });
        Assert.assertEquals(remotes, tried);
        Assert.assertArrayEquals(DATA, received.get("/allowed/sink/failover"));
    }

    @Test
    public void testTryEachAllFail() throws Exception {
        List<URL> remotes = Arrays.asList(url("/allowed/missing"), url("/allowed/missing-secret-token"));
        try {
            ThirdPartyTransferAction.tryEach(remotes,
                remote -> ThirdPartyTransferAction.copyBytes(remote, policy, url("/allowed/sink/never"), null));
            Assert.fail("expected TransferException");
        } catch (TransferException expected) {
            log.info("caught expected: " + expected.getMessage());
            Assert.assertTrue(expected.getMessage(), expected.getMessage().startsWith("TransferFailed"));
            Assert.assertFalse("message must not contain the remote path", expected.getMessage().contains("secret-token"));
        }
        Assert.assertNull(received.get("/allowed/sink/never"));
    }

    @Test
    public void testTryEachQuotaNotRetried() throws Exception {
        // a full destination fails the same way for every source: no failover
        List<URL> remotes = Arrays.asList(url("/allowed/data"), url("/allowed/data"));
        AtomicInteger attempts = new AtomicInteger();
        try {
            ThirdPartyTransferAction.tryEach(remotes, remote -> {
                attempts.incrementAndGet();
                ThirdPartyTransferAction.copyBytes(remote, policy, url("/allowed/full"), null);
            });
            Assert.fail("expected ByteLimitExceededException");
        } catch (ByteLimitExceededException expected) {
            log.debug("caught expected: " + expected);
        }
        Assert.assertEquals(1, attempts.get());
    }
}
