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

import java.net.MalformedURLException;
import java.net.URL;
import java.security.AccessControlException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import org.apache.log4j.Logger;

/**
 * Policy for server-side (third-party) transfers: pullToVoSpace and pushFromVoSpace.
 *
 * <p>In those directions the service itself opens an HTTP connection to a URL supplied
 * by the caller. Without a policy that is a server-side request forgery (SSRF) vector:
 * a caller could make the service read from (pullToVoSpace) or write to (pushFromVoSpace)
 * internal endpoints that are reachable from the service but not from the caller, for
 * example cluster-internal services or cloud metadata endpoints. This class is a simple
 * allow-list: a remote URL is accepted only if it matches one of the configured prefixes.
 *
 * <p>A prefix is an absolute http(s) URL. A remote URL matches a prefix when:
 * <ul>
 * <li>the scheme is the same (case-insensitive),</li>
 * <li>the host is the same (case-insensitive, no wildcards),</li>
 * <li>the effective port is the same (default port of the scheme if not specified),</li>
 * <li>the path starts with the prefix path on a path segment boundary,
 *     so prefix {@code /data} matches {@code /data} and {@code /data/x} but not {@code /database}.</li>
 * </ul>
 *
 * <p>Remote URLs with user-info (user:password@host) or with "." or ".." path segments
 * (in plain or percent-encoded form) are always rejected because they could be used to
 * escape a path prefix once the remote server normalises the path.
 *
 * <p>The policy also limits the number of HTTP redirects the service will follow from a
 * remote endpoint; every redirect target must itself be allowed by the policy.
 */
public class ThirdPartyTransferPolicy {
    private static final Logger log = Logger.getLogger(ThirdPartyTransferPolicy.class);

    /**
     * Default maximum number of redirects followed when reading from a remote endpoint.
     */
    public static final int DEFAULT_MAX_REDIRECTS = 3;

    private final List<URL> allowedPrefixes = new ArrayList<>();
    private int maxRedirects = DEFAULT_MAX_REDIRECTS;

    /**
     * Create a policy from a list of allowed URL prefixes.
     *
     * @param allowedPrefixes absolute http or https URLs; must not be null or empty
     * @throws IllegalArgumentException if the list is empty or a prefix is not a valid http(s) URL
     */
    public ThirdPartyTransferPolicy(List<String> allowedPrefixes) {
        if (allowedPrefixes == null || allowedPrefixes.isEmpty()) {
            throw new IllegalArgumentException("allowedPrefixes cannot be null or empty");
        }
        for (String s : allowedPrefixes) {
            URL u = toURL(s);
            if (u.getUserInfo() != null || u.getQuery() != null || u.getRef() != null) {
                throw new IllegalArgumentException("invalid allowed prefix (user-info, query, fragment not allowed): " + s);
            }
            this.allowedPrefixes.add(u);
            log.debug("allowed prefix: " + u);
        }
    }

    /**
     * @return the configured allowed prefixes (read-only)
     */
    public List<URL> getAllowedPrefixes() {
        return Collections.unmodifiableList(allowedPrefixes);
    }

    /**
     * @return maximum number of redirects to follow from a remote endpoint
     */
    public int getMaxRedirects() {
        return maxRedirects;
    }

    /**
     * Set the maximum number of redirects to follow from a remote endpoint (0: never follow).
     *
     * @param maxRedirects non-negative number of redirects
     */
    public void setMaxRedirects(int maxRedirects) {
        if (maxRedirects < 0) {
            throw new IllegalArgumentException("maxRedirects cannot be negative: " + maxRedirects);
        }
        this.maxRedirects = maxRedirects;
    }

    /**
     * Check if a remote URL is allowed by this policy.
     *
     * @param url remote URL
     * @return true if the URL matches one of the allowed prefixes
     */
    public boolean isAllowed(URL url) {
        if (url == null) {
            return false;
        }
        if (!isHttp(url.getProtocol()) || url.getHost() == null || url.getHost().isEmpty()) {
            return false;
        }
        if (url.getUserInfo() != null) {
            return false;
        }
        String path = url.getPath();
        if (path == null || path.isEmpty()) {
            path = "/";
        }
        if (hasDotSegment(path)) {
            return false;
        }
        for (URL p : allowedPrefixes) {
            if (p.getProtocol().equalsIgnoreCase(url.getProtocol())
                    && p.getHost().equalsIgnoreCase(url.getHost())
                    && p.getDefaultPort() == url.getDefaultPort()
                    && effectivePort(p) == effectivePort(url)
                    && pathMatches(p.getPath(), path)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Check that a remote URL is allowed by this policy.
     *
     * @param url remote URL
     * @throws AccessControlException if the URL is not allowed (PermissionDenied)
     */
    public void checkAllowed(URL url) {
        if (!isAllowed(url)) {
            // only report scheme://host:port so that pre-signed secrets in the path or query are not echoed
            throw new AccessControlException("remote endpoint not allowed by service policy: " + describe(url));
        }
    }

    /**
     * Short description of a URL for logging and error messages: scheme://host[:port] only.
     * Remote endpoints for third-party transfers are usually pre-signed and carry secrets
     * in the path or query string, so the full URL must never be logged.
     *
     * @param url a URL, may be null
     * @return scheme://host[:port] or "null"
     */
    public static String describe(URL url) {
        if (url == null) {
            return "null";
        }
        StringBuilder sb = new StringBuilder();
        sb.append(url.getProtocol()).append("://").append(url.getHost());
        if (url.getPort() != -1) {
            sb.append(":").append(url.getPort());
        }
        return sb.toString();
    }

    @Override
    public String toString() {
        return ThirdPartyTransferPolicy.class.getSimpleName() + "[" + allowedPrefixes + ",maxRedirects=" + maxRedirects + "]";
    }

    private static URL toURL(String s) {
        try {
            URL u = new URL(s);
            if (!isHttp(u.getProtocol()) || u.getHost() == null || u.getHost().isEmpty()) {
                throw new IllegalArgumentException("invalid allowed prefix (expected http(s)://host/...): " + s);
            }
            return u;
        } catch (MalformedURLException ex) {
            throw new IllegalArgumentException("invalid allowed prefix: " + s, ex);
        }
    }

    private static boolean isHttp(String scheme) {
        return "https".equalsIgnoreCase(scheme) || "http".equalsIgnoreCase(scheme);
    }

    private static int effectivePort(URL u) {
        return (u.getPort() == -1 ? u.getDefaultPort() : u.getPort());
    }

    // prefix /a/b matches /a/b, /a/b/ and /a/b/c but not /a/bc
    static boolean pathMatches(String prefixPath, String path) {
        if (prefixPath == null || prefixPath.isEmpty() || "/".equals(prefixPath)) {
            return true; // whole host allowed
        }
        if (prefixPath.endsWith("/")) {
            return path.startsWith(prefixPath);
        }
        return path.equals(prefixPath) || path.startsWith(prefixPath + "/");
    }

    // true if the path could be normalised by the remote server into a different path:
    // a "." or ".." segment, a backslash, or a percent-encoded dot, slash or backslash
    // (encoded forms have no legitimate use in a data URL path and are rejected outright)
    static boolean hasDotSegment(String path) {
        String lower = path.toLowerCase(Locale.ROOT);
        if (lower.contains("%2e") || lower.contains("%2f") || lower.contains("%5c") || path.contains("\\")) {
            return true;
        }
        for (String seg : path.split("/")) {
            if (".".equals(seg) || "..".equals(seg)) {
                return true;
            }
        }
        return false;
    }
}
