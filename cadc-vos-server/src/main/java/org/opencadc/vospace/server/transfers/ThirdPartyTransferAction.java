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
import ca.nrc.cadc.net.HttpGet;
import ca.nrc.cadc.net.HttpUpload;
import ca.nrc.cadc.reg.Standards;
import ca.nrc.cadc.uws.ExecutionPhase;
import ca.nrc.cadc.uws.Job;
import ca.nrc.cadc.uws.Result;
import ca.nrc.cadc.uws.server.JobUpdater;
import java.io.IOException;
import java.io.InputStream;
import java.net.MalformedURLException;
import java.net.URI;
import java.net.URL;
import java.security.AccessControlException;
import java.security.PrivilegedActionException;
import java.security.PrivilegedExceptionAction;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Set;
import javax.security.auth.Subject;
import org.apache.log4j.Logger;
import org.opencadc.vospace.VOSURI;
import org.opencadc.vospace.server.NodePersistence;
import org.opencadc.vospace.server.auth.VOSpaceAuthorizer;
import org.opencadc.vospace.transfer.Direction;
import org.opencadc.vospace.transfer.Protocol;
import org.opencadc.vospace.transfer.Transfer;

/**
 * Base class for server-side (third-party) transfers: pullToVoSpace and pushFromVoSpace
 * (VOSpace 2.1 sections 6.4.2 and 6.4.4). In both directions the client supplies a list of
 * remote endpoints in the transfer protocols and the service moves the bytes itself, so a
 * client can move data between two services (for example two cavern instances, or cavern and
 * an object store) without the bytes passing through the client.
 *
 * <p>Design:
 * <ul>
 * <li>The local side of the transfer uses the service's own TransferGenerator to create a
 *     pre-authorized URL (pushToVoSpace for pullToVoSpace, pullFromVoSpace for pushFromVoSpace).
 *     The bytes therefore go through the normal files endpoint of the service, so quota checks,
 *     checksums, content metadata and node busy state are handled exactly as for a client upload or
 *     download, and no new byte-level method is needed in NodePersistence.</li>
 * <li>The remote side must be a pre-authorized (pre-signed) URL. The caller's credentials are
 *     never forwarded: all HTTP requests are made as an anonymous Subject, and protocols that
 *     request a securityMethod other than anon are skipped.</li>
 * <li>Remote endpoints must be allowed by the ThirdPartyTransferPolicy returned by
 *     NodePersistence.getThirdPartyTransferPolicy(). If no policy is configured the directions
 *     are not supported (the behaviour before this class existed).</li>
 * <li>The remote endpoints are tried in order until one succeeds (VOSpace 2.1: "The service SHOULD
 *     try each protocol option in turn until one succeeds or all have been tried"). A quota failure
 *     on the local side is not retried because it would fail the same way for every endpoint.</li>
 * <li>The job result is the URI of the local DataNode ("dataNode"). Remote URLs are never written
 *     to the job results, logs, or error messages (only scheme://host:port) because pre-signed URLs
 *     carry secrets.</li>
 * </ul>
 */
public abstract class ThirdPartyTransferAction extends VOSpaceTransfer {
    private static final Logger log = Logger.getLogger(ThirdPartyTransferAction.class);

    // milliseconds; generous read timeout because remote storage may be slow to start streaming
    static final int CONNECT_TIMEOUT = 30 * 1000;
    static final int READ_TIMEOUT = 300 * 1000;

    protected final VOSpaceAuthorizer authorizer;
    protected ThirdPartyTransferPolicy policy;

    protected ThirdPartyTransferAction(NodePersistence per, JobUpdater ju, Job job, Transfer transfer) {
        super(per, ju, job, transfer);
        this.authorizer = new VOSpaceAuthorizer(nodePersistence);
    }

    /**
     * @return the protocols accepted for the remote endpoints in this direction
     */
    protected abstract Set<URI> getRemoteProtocols();

    /**
     * Perform the transfer between the target node and one of the remote endpoints.
     *
     * @param target the target node from the transfer request
     * @param remoteEndpoints remote endpoints allowed by the policy, in order of preference
     * @return the URI of the local DataNode that was written or read
     * @throws Exception failure, mapped to a UWS error by TransferRunner
     */
    protected abstract VOSURI doTransfer(VOSURI target, List<URL> remoteEndpoints) throws Exception;

    @Override
    public void doAction() throws Exception {
        // async job: QUEUED -> EXECUTING
        ExecutionPhase ep = jobUpdater.setPhase(job.getID(), ExecutionPhase.QUEUED, ExecutionPhase.EXECUTING, new Date());
        if (!ExecutionPhase.EXECUTING.equals(ep)) {
            log.debug(job.getID() + ": QUEUED -> EXECUTING [FAILED] -- DONE");
            return;
        }
        log.debug(job.getID() + ": QUEUED -> EXECUTING [OK]");
        job.setExecutionPhase(ep);

        this.policy = nodePersistence.getThirdPartyTransferPolicy();
        if (policy == null) {
            throw new UnsupportedOperationException(transfer.getDirection().getValue() + " not supported by this service");
        }
        confirmSingleTarget(transfer);
        VOSURI target = new VOSURI(transfer.getTargets().get(0));
        List<URL> remoteEndpoints = getRemoteEndpoints(transfer.getProtocols(), getRemoteProtocols(), policy);

        VOSURI dataNode = doTransfer(target, remoteEndpoints);

        // final job state
        List<Result> resultsList = new ArrayList<>();
        resultsList.add(new Result(TransferDetailsServlet.DATA_NODE, dataNode.getURI()));
        job.setResultsList(resultsList);
        ep = jobUpdater.setPhase(job.getID(), ExecutionPhase.EXECUTING, ExecutionPhase.COMPLETED, resultsList, new Date());
        if (!ExecutionPhase.COMPLETED.equals(ep)) {
            log.debug(job.getID() + ": EXECUTING -> COMPLETED [FAILED] -- DONE");
            return;
        }
        log.debug(job.getID() + ": EXECUTING -> COMPLETED [OK]");
    }

    /**
     * Select the usable remote endpoints from the protocols in the transfer request.
     *
     * @param protocols protocols from the transfer request
     * @param supported protocol URIs accepted in this direction
     * @param policy policy the endpoints must satisfy
     * @return usable endpoints in request order, never empty
     * @throws TransferException if no protocol is usable (ProtocolNotSupported)
     * @throws AccessControlException if usable protocols exist but every endpoint is refused by the policy
     */
    static List<URL> getRemoteEndpoints(List<Protocol> protocols, Set<URI> supported, ThirdPartyTransferPolicy policy)
            throws TransferException {
        List<URL> ret = new ArrayList<>();
        int denied = 0;
        for (Protocol p : protocols) {
            if (!supported.contains(p.getUri())) {
                log.debug("unsupported protocol: " + p.getUri() + " -- SKIP");
                continue;
            }
            URI sm = p.getSecurityMethod();
            if (sm != null && !Standards.SECURITY_METHOD_ANON.equals(sm)) {
                // the caller's credentials are never forwarded to a remote endpoint
                log.debug("unsupported securityMethod: " + sm + " -- SKIP");
                continue;
            }
            if (p.getEndpoint() == null) {
                log.debug("protocol without endpoint: " + p.getUri() + " -- SKIP");
                continue;
            }
            URL u;
            try {
                u = new URL(p.getEndpoint());
            } catch (MalformedURLException ex) {
                log.debug("invalid endpoint URL -- SKIP");
                continue;
            }
            if (!policy.isAllowed(u)) {
                log.debug("endpoint not allowed by policy: " + ThirdPartyTransferPolicy.describe(u) + " -- SKIP");
                denied++;
                continue;
            }
            ret.add(u);
        }
        if (ret.isEmpty()) {
            if (denied > 0) {
                throw new AccessControlException("remote endpoint(s) not allowed by service policy");
            }
            throw new TransferException("ProtocolNotSupported: expected anon " + supported + " with endpoint");
        }
        return ret;
    }

    /**
     * Get a pre-authorized URL for the local node from the service TransferGenerator.
     * This must be called as the caller (not anonymous) so the generator can authorize the
     * caller and embed their identity in the pre-auth token.
     *
     * @param target local node
     * @param direction pushToVoSpace (to write the node) or pullFromVoSpace (to read the node)
     * @param protocols requested protocols in order of preference
     * @return a URL that can be used without credentials
     * @throws Exception if the generator fails or cannot produce a pre-authorized URL
     */
    protected URL getLocalEndpoint(VOSURI target, Direction direction, URI... protocols) throws Exception {
        Transfer t = new Transfer(target.getURI(), direction);
        for (URI p : protocols) {
            t.getProtocols().add(new Protocol(p)); // no securityMethod: anon aka pre-authorized
        }
        List<Protocol> endpoints = nodePersistence.getTransferGenerator().getEndpoints(target, t, new ArrayList<>());
        for (Protocol p : endpoints) {
            if (p.getEndpoint() != null && p.getSecurityMethod() == null) {
                return new URL(p.getEndpoint());
            }
        }
        throw new RuntimeException("CONFIG: TransferGenerator did not create a pre-authorized "
                + direction.getValue() + " URL for " + target.getPath());
    }

    /**
     * Try each remote endpoint in order until one transfer succeeds.
     *
     * @param remoteEndpoints remote endpoints in order of preference
     * @param attempt transfer using one remote endpoint
     * @throws ByteLimitExceededException if the destination quota is exceeded (not retried)
     * @throws TransferException if all endpoints failed (TransferFailed)
     */
    static void tryEach(List<URL> remoteEndpoints, Attempt attempt) throws Exception {
        String lastError = null;
        for (URL remote : remoteEndpoints) {
            try {
                log.debug("transfer attempt: " + ThirdPartyTransferPolicy.describe(remote));
                attempt.run(remote);
                log.debug("transfer attempt: " + ThirdPartyTransferPolicy.describe(remote) + " [OK]");
                return;
            } catch (ByteLimitExceededException ex) {
                // the local quota does not depend on the remote endpoint: fail now
                throw ex;
            } catch (Exception ex) {
                // exception messages can contain the full (pre-signed) URL: keep only the type
                lastError = ex.getClass().getSimpleName() + " from " + ThirdPartyTransferPolicy.describe(remote);
                log.debug("transfer attempt failed: " + lastError, ex);
            }
        }
        throw new TransferException("TransferFailed: " + remoteEndpoints.size() + " endpoint(s) tried, last error: " + lastError);
    }

    /**
     * Transfer with one remote endpoint.
     */
    interface Attempt {
        void run(URL remote) throws Exception;
    }

    /**
     * Stream bytes from a source URL to a destination URL with an HTTP GET and an HTTP PUT.
     * Both requests are made as an anonymous Subject so the caller's credentials are never
     * sent anywhere; both URLs must be pre-authorized. A null policy marks the local side, which
     * is trusted and is never redirected.
     *
     * @param source URL to GET
     * @param sourcePolicy policy for the source and its redirects, or null if the source is local
     * @param destination URL to PUT
     * @param destinationPolicy policy for the destination, or null if the destination is local
     * @throws Exception from either request; quota failures from the destination are thrown as
     *     ByteLimitExceededException
     */
    static void copyBytes(URL source, ThirdPartyTransferPolicy sourcePolicy,
            URL destination, ThirdPartyTransferPolicy destinationPolicy) throws Exception {
        Subject anon = new Subject(); // no principals and no credentials
        try {
            Subject.doAs(anon, (PrivilegedExceptionAction<Void>) () -> {
                doCopyBytes(source, sourcePolicy, destination, destinationPolicy);
                return null;
            });
        } catch (PrivilegedActionException ex) {
            throw ex.getException();
        }
    }

    private static void doCopyBytes(URL source, ThirdPartyTransferPolicy sourcePolicy,
            URL destination, ThirdPartyTransferPolicy destinationPolicy) throws Exception {
        if (destinationPolicy != null) {
            destinationPolicy.checkAllowed(destination);
        }
        HttpGet get = openSource(source, sourcePolicy);
        try (InputStream in = get.getInputStream()) {
            HttpUpload put = new HttpUpload(in, destination);
            // note: HttpUpload never follows redirects, so the checked destination is the only target
            put.setConnectionTimeout(CONNECT_TIMEOUT);
            put.setReadTimeout(READ_TIMEOUT);
            // pass through the metadata so the destination can verify what it receives
            long len = get.getContentLength();
            if (len >= 0) {
                put.setRequestProperty("Content-Length", Long.toString(len));
            }
            if (get.getContentType() != null) {
                put.setRequestProperty("Content-Type", get.getContentType());
            }
            if (get.getContentMD5() != null) {
                put.setRequestProperty("Content-MD5", get.getContentMD5());
            }
            put.run();
            if (put.getThrowable() != null) {
                Throwable t = put.getThrowable();
                if (t instanceof Exception) {
                    throw (Exception) t;
                }
                throw new RuntimeException("PUT failed", t);
            }
            int code = put.getResponseCode();
            if (code >= 300) {
                throw new IOException("unexpected PUT response: " + code);
            }
        }
    }

    // GET the source, following redirects manually so that every redirect target is checked
    static HttpGet openSource(URL source, ThirdPartyTransferPolicy policy) throws Exception {
        int maxRedirects = (policy == null ? 0 : policy.getMaxRedirects());
        URL cur = source;
        for (int i = 0; ; i++) {
            if (policy != null) {
                policy.checkAllowed(cur);
            }
            HttpGet get = new HttpGet(cur, true);
            get.setFollowRedirects(false);
            get.setConnectionTimeout(CONNECT_TIMEOUT);
            get.setReadTimeout(READ_TIMEOUT);
            get.prepare();
            URL redirect = get.getRedirectURL();
            if (redirect == null) {
                return get;
            }
            InputStream body = get.getInputStream();
            if (body != null) {
                body.close();
            }
            if (i >= maxRedirects) {
                throw new TransferException("TransferFailed: too many redirects from " + ThirdPartyTransferPolicy.describe(source));
            }
            log.debug("redirect: " + ThirdPartyTransferPolicy.describe(cur) + " -> " + ThirdPartyTransferPolicy.describe(redirect));
            cur = redirect;
        }
    }
}
