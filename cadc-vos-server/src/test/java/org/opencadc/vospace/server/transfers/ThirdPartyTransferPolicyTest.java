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

import ca.nrc.cadc.util.Log4jInit;
import java.net.URL;
import java.security.AccessControlException;
import java.util.Arrays;
import java.util.Collections;
import org.apache.log4j.Level;
import org.apache.log4j.Logger;
import org.junit.Assert;
import org.junit.Test;

/**
 * Tests for the allow-list rules that protect pullToVoSpace and pushFromVoSpace
 * against server-side request forgery.
 */
public class ThirdPartyTransferPolicyTest {
    private static final Logger log = Logger.getLogger(ThirdPartyTransferPolicyTest.class);

    static {
        Log4jInit.setLevel("org.opencadc.vospace", Level.INFO);
    }

    private final ThirdPartyTransferPolicy policy = new ThirdPartyTransferPolicy(Arrays.asList(
            "https://storage.example.net/cavern/files",       // cavern files endpoint (preauth URLs below it)
            "https://data.example.net/files",                // path prefix
            "http://legacy.example.net:8080/"));             // whole host, explicit port

    @Test
    public void testInvalidPrefixes() {
        String[] invalid = new String[] {
            "ftp://storage.example.net/",                    // not http(s)
            "not a url",
            "https:///no-host",
            "https://user:secret@storage.example.net/",      // user-info
            "https://storage.example.net/?token=abc",        // query
            "https://storage.example.net/#frag"              // fragment
        };
        for (String s : invalid) {
            try {
                new ThirdPartyTransferPolicy(Collections.singletonList(s));
                Assert.fail("expected IllegalArgumentException: " + s);
            } catch (IllegalArgumentException expected) {
                log.debug("caught expected: " + expected);
            }
        }
        try {
            new ThirdPartyTransferPolicy(Collections.emptyList());
            Assert.fail("expected IllegalArgumentException: empty list");
        } catch (IllegalArgumentException expected) {
            log.debug("caught expected: " + expected);
        }
    }

    @Test
    public void testAllowed() throws Exception {
        Assert.assertTrue(policy.isAllowed(new URL("https://data.example.net/files")));
        Assert.assertTrue(policy.isAllowed(new URL("https://data.example.net/files/")));
        Assert.assertTrue(policy.isAllowed(new URL("https://data.example.net/files/a/b.fits")));
        Assert.assertTrue(policy.isAllowed(new URL("https://DATA.example.net/files/a.fits")));   // host case
        Assert.assertTrue(policy.isAllowed(new URL("HTTPS://data.example.net/files/a.fits")));   // scheme case
        Assert.assertTrue(policy.isAllowed(new URL("https://data.example.net:443/files/a.fits"))); // default port
        Assert.assertTrue(policy.isAllowed(new URL("https://data.example.net/files/a.fits?sig=x"))); // pre-signed query
        Assert.assertTrue(policy.isAllowed(new URL("https://storage.example.net/cavern/files/preauth:TOKEN/home/x")));
        Assert.assertTrue(policy.isAllowed(new URL("http://legacy.example.net:8080/anything")));
    }

    @Test
    public void testDenied() throws Exception {
        // different host, scheme, or port
        Assert.assertFalse(policy.isAllowed(new URL("https://evil.example.net/files/a.fits")));
        Assert.assertFalse(policy.isAllowed(new URL("https://data.example.net.evil.org/files/a.fits")));
        Assert.assertFalse(policy.isAllowed(new URL("http://data.example.net/files/a.fits")));
        Assert.assertFalse(policy.isAllowed(new URL("https://data.example.net:8443/files/a.fits")));
        Assert.assertFalse(policy.isAllowed(new URL("http://legacy.example.net/anything")));
        Assert.assertFalse(policy.isAllowed(new URL("http://169.254.169.254/latest/meta-data/")));

        // path prefix only on a segment boundary
        Assert.assertFalse(policy.isAllowed(new URL("https://data.example.net/filesystem/a.fits")));
        Assert.assertFalse(policy.isAllowed(new URL("https://data.example.net/")));
        Assert.assertFalse(policy.isAllowed(new URL("https://storage.example.net/cavern/filesX/preauth:T/x")));

        // path tricks that a remote server could normalise outside the prefix
        Assert.assertFalse(policy.isAllowed(new URL("https://data.example.net/files/../admin")));
        Assert.assertFalse(policy.isAllowed(new URL("https://data.example.net/files/./a")));
        Assert.assertFalse(policy.isAllowed(new URL("https://data.example.net/files/%2e%2e/admin")));
        Assert.assertFalse(policy.isAllowed(new URL("https://data.example.net/files/%2E%2E/admin")));
        Assert.assertFalse(policy.isAllowed(new URL("https://data.example.net/files%2f..%2fadmin")));
        Assert.assertFalse(policy.isAllowed(new URL("https://data.example.net/files/..%5cadmin")));

        // credentials in the URL
        Assert.assertFalse(policy.isAllowed(new URL("https://user:pw@data.example.net/files/a.fits")));

        // not http
        Assert.assertFalse(policy.isAllowed(new URL("file:///etc/passwd")));
        Assert.assertFalse(policy.isAllowed(null));
    }

    @Test
    public void testCheckAllowedHidesSecrets() throws Exception {
        URL u = new URL("https://evil.example.net/secret-token/a.fits?sig=SECRET");
        try {
            policy.checkAllowed(u);
            Assert.fail("expected AccessControlException");
        } catch (AccessControlException expected) {
            log.info("caught expected: " + expected.getMessage());
            Assert.assertTrue(expected.getMessage().contains("https://evil.example.net"));
            Assert.assertFalse("message must not contain the path", expected.getMessage().contains("secret-token"));
            Assert.assertFalse("message must not contain the query", expected.getMessage().contains("SECRET"));
        }
        policy.checkAllowed(new URL("https://data.example.net/files/a.fits")); // no exception
    }

    @Test
    public void testDescribe() throws Exception {
        Assert.assertEquals("null", ThirdPartyTransferPolicy.describe(null));
        Assert.assertEquals("https://h.example.net", ThirdPartyTransferPolicy.describe(new URL("https://h.example.net/p?q=1")));
        Assert.assertEquals("http://h.example.net:8080", ThirdPartyTransferPolicy.describe(new URL("http://h.example.net:8080/p")));
    }

    @Test
    public void testMaxRedirects() {
        ThirdPartyTransferPolicy p = new ThirdPartyTransferPolicy(Collections.singletonList("https://h.example.net/"));
        Assert.assertEquals(ThirdPartyTransferPolicy.DEFAULT_MAX_REDIRECTS, p.getMaxRedirects());
        p.setMaxRedirects(0);
        Assert.assertEquals(0, p.getMaxRedirects());
        try {
            p.setMaxRedirects(-1);
            Assert.fail("expected IllegalArgumentException");
        } catch (IllegalArgumentException expected) {
            log.debug("caught expected: " + expected);
        }
    }

    @Test
    public void testPathMatches() {
        Assert.assertTrue(ThirdPartyTransferPolicy.pathMatches("", "/x"));
        Assert.assertTrue(ThirdPartyTransferPolicy.pathMatches("/", "/x"));
        Assert.assertTrue(ThirdPartyTransferPolicy.pathMatches("/a/b", "/a/b"));
        Assert.assertTrue(ThirdPartyTransferPolicy.pathMatches("/a/b", "/a/b/c"));
        Assert.assertTrue(ThirdPartyTransferPolicy.pathMatches("/a/b/", "/a/b/c"));
        Assert.assertFalse(ThirdPartyTransferPolicy.pathMatches("/a/b", "/a/bc"));
        Assert.assertFalse(ThirdPartyTransferPolicy.pathMatches("/a/b/", "/a/b"));
        Assert.assertFalse(ThirdPartyTransferPolicy.pathMatches("/a/b", "/a"));
    }
}
