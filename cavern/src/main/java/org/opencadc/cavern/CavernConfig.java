/*
 ************************************************************************
 *******************  CANADIAN ASTRONOMY DATA CENTRE  *******************
 **************  CENTRE CANADIEN DE DONNÉES ASTRONOMIQUES  **************
 *
 *  (c) 2024.                            (c) 2024.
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

package org.opencadc.cavern;

import ca.nrc.cadc.auth.AuthenticationUtil;
import ca.nrc.cadc.auth.HttpPrincipal;
import ca.nrc.cadc.auth.IdentityManager;
import ca.nrc.cadc.auth.PosixPrincipal;
import ca.nrc.cadc.util.InvalidConfigException;
import ca.nrc.cadc.util.MultiValuedProperties;
import ca.nrc.cadc.util.PropertiesReader;
import ca.nrc.cadc.util.StringUtil;
import java.io.File;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import javax.security.auth.Subject;
import org.apache.log4j.Logger;
import org.opencadc.cavern.nodes.NoQuotaPlugin;
import org.opencadc.cavern.nodes.QuotaPlugin;
import org.opencadc.gms.GroupURI;
import org.opencadc.vospace.server.transfers.ThirdPartyTransferPolicy;

public class CavernConfig {

    private static final Logger log = Logger.getLogger(CavernConfig.class);

    // The challenge type (after the authorization header and before the token) for API Key authentication.  This is isolated in Cavern for now.
    public static final String ALLOCATION_API_KEY_HEADER_CHALLENGE_TYPE = "admin-api-key";

    public static final String CAVERN_PROPERTIES = "cavern.properties";
    private static final String CAVERN_KEY = CavernConfig.class.getPackage().getName();
    public static final String RESOURCE_ID = CAVERN_KEY + ".resourceID";
    public static final String FILESYSTEM_BASE_DIR = CAVERN_KEY + ".filesystem.baseDir";
    public static final String FILESYSTEM_SUB_PATH = CAVERN_KEY + ".filesystem.subPath";
    public static final String ROOT_OWNER = CAVERN_KEY + ".filesystem.rootOwner";
    public static final String SSHFS_SERVER_BASE = CAVERN_KEY + ".sshfs.serverBase";
    
    // HACK (temporary?): provide complete matching PosixPrincipal for root owner
    public static final String ROOT_OWNER_USERNAME = CAVERN_KEY + ".filesystem.rootOwner.username";
    public static final String ROOT_OWNER_UID = CAVERN_KEY + ".filesystem.rootOwner.uid";
    public static final String ROOT_OWNER_GID = CAVERN_KEY + ".filesystem.rootOwner.gid";
    
    public static final String ALLOCATION_PARENT = CAVERN_KEY + ".allocationParent";
    public static final String SELF_ALLOCATE = CAVERN_KEY + ".selfAllocateGroup";

    // Default quota in GB for new allocations, if not specified in the allocation request.
    public static final String DEFAULT_QUOTA_GB = CAVERN_KEY + ".defaultQuotaGB";

    public static final String QUOTA_PLUGIN_IMPLEMENTATION = QuotaPlugin.class.getName();

    // Allowed remote URL prefixes for third-party transfers (pullToVoSpace, pushFromVoSpace).
    // Multi-valued; if not set, third-party transfers are disabled.
    public static final String THIRD_PARTY_ALLOWED_URL = CAVERN_KEY + ".thirdParty.allowedURL";
    
    private final URI resourceID;
    private final List<String> allocationParents = new ArrayList<>();
    private final Set<GroupURI> selfAllocateGroups = new TreeSet<>();
    private final ThirdPartyTransferPolicy thirdPartyTransferPolicy;

    // Configuration for Permissions API Client
    private final PermissionsClientConfig permissionsClientConfig;

    // Default quota in bytes for new allocations, if not specified in the allocation request.
    // If null, no default quota is set.
    public final Long defaultQuotaBytes;
    
    private final Path root;
    private final Path secrets;
    
    // generated and assigned by CavernInitAction
    File privateKey;
    File publicKey;
    
    private final MultiValuedProperties mvp;

    public CavernConfig() {
        PropertiesReader propertiesReader = new PropertiesReader(CAVERN_PROPERTIES);
        this.mvp = propertiesReader.getAllProperties();
        if (mvp.isEmpty()) {
            throw new IllegalStateException("CONFIG: file not found or no properties found in file - "
                    + CAVERN_PROPERTIES);
        }

        PermissionsClientConfig pcc = new PermissionsClientConfig();
        if (pcc.isConfigured()) {
            this.permissionsClientConfig = pcc;
            log.info(permissionsClientConfig);
        } else {
            this.permissionsClientConfig = null;
        }

        StringBuilder sb = new StringBuilder();
        sb.append("CONFIG: incomplete/invalid: ");

        // required:
        final boolean resourceProp = checkProperty(mvp, sb, RESOURCE_ID, true);
        final boolean baseDirProp = checkProperty(mvp, sb, FILESYSTEM_BASE_DIR, true);
        final boolean subPathProp = checkProperty(mvp, sb, FILESYSTEM_SUB_PATH, true);
        final boolean rootOwnerProp = checkProperty(mvp, sb, ROOT_OWNER, true);
        // optional:
        checkProperty(mvp, sb, SSHFS_SERVER_BASE, false);
        checkProperty(mvp, sb, ALLOCATION_PARENT, false);
        checkProperty(mvp, sb, SELF_ALLOCATE, false);
        checkProperty(mvp, sb, QUOTA_PLUGIN_IMPLEMENTATION, false);
        checkProperty(mvp, sb, THIRD_PARTY_ALLOWED_URL, false);

        if (!resourceProp || !baseDirProp || !subPathProp || !rootOwnerProp) {
            throw new InvalidConfigException(sb.toString());
        }

        String s = mvp.getFirstPropertyValue(RESOURCE_ID);
        
        String baseDir = mvp.getFirstPropertyValue(CavernConfig.FILESYSTEM_BASE_DIR);
        String subPath = mvp.getFirstPropertyValue(CavernConfig.FILESYSTEM_SUB_PATH);

        this.root = Paths.get(baseDir, subPath);
        this.resourceID = URI.create(s);
        log.info(RESOURCE_ID + " = " + resourceID);
        
        for (String sap : mvp.getProperty(ALLOCATION_PARENT)) {
            String ap = sap;
            if (ap.charAt(0) == '/') {
                ap = ap.substring(1);
            }
            if (!ap.isEmpty() && ap.charAt(ap.length() - 1) == '/') {
                ap = ap.substring(0, ap.length() - 1);
            }
            if (ap.indexOf('/') >= 0) {
                throw new InvalidConfigException("invalid " + ALLOCATION_PARENT + ": " + sap
                    + " reason: must be a top-level container node name");
            }
            // empty string means root, otherwise child of root
            allocationParents.add(ap);
            log.info(ALLOCATION_PARENT + " = " + ap);
        }

        for (String sag : mvp.getProperty(SELF_ALLOCATE)) {
            try {
                URI uri = new URI(sag);
                GroupURI guri = new GroupURI(uri);
                this.selfAllocateGroups.add(guri);
                log.info(SELF_ALLOCATE + " = " + guri);
            } catch (URISyntaxException ex) {
                throw new InvalidConfigException(SELF_ALLOCATE + " = " + sag + " INVALID GroupURI");
            }
        }

        List<String> allowedURLs = mvp.getProperty(THIRD_PARTY_ALLOWED_URL);
        if (allowedURLs.isEmpty()) {
            this.thirdPartyTransferPolicy = null;
            log.info(THIRD_PARTY_ALLOWED_URL + " not set: third-party transfers disabled");
        } else {
            try {
                this.thirdPartyTransferPolicy = new ThirdPartyTransferPolicy(allowedURLs);
                log.info(THIRD_PARTY_ALLOWED_URL + " = " + allowedURLs);
            } catch (IllegalArgumentException ex) {
                throw new InvalidConfigException(THIRD_PARTY_ALLOWED_URL + " invalid: " + ex.getMessage());
            }
        }

        final String configuredDefaultQuotaGB = mvp.getFirstPropertyValue(CavernConfig.DEFAULT_QUOTA_GB);
        if (configuredDefaultQuotaGB != null) {
            try {
                final double parsedQuotaGB = Double.parseDouble(configuredDefaultQuotaGB);
                this.defaultQuotaBytes = (long) (parsedQuotaGB * 1024L * 1024L * 1024L); // convert GB to bytes
            } catch (NumberFormatException e) {
                throw new InvalidConfigException(CavernConfig.DEFAULT_QUOTA_GB + " must be a valid number: (" + configuredDefaultQuotaGB + ")");
            }
        } else {
            this.defaultQuotaBytes = null;
        }
        log.info(DEFAULT_QUOTA_GB + " = " + configuredDefaultQuotaGB + " aka " + defaultQuotaBytes + " bytes");

        this.secrets = Paths.get(baseDir, "secrets");
    }

    public URI getResourceID() {
        return resourceID;
    }
    
    public Path getRoot() {
        return root;
    }
    
    public List<String> getAllocationParents() {
        return allocationParents;
    }

    public Set<GroupURI> getSelfAllocateGroups() {
        return selfAllocateGroups;
    }

    /**
     * Policy for third-party transfers (pullToVoSpace, pushFromVoSpace).
     *
     * @return the policy, or null if third-party transfers are disabled
     */
    public ThirdPartyTransferPolicy getThirdPartyTransferPolicy() {
        return thirdPartyTransferPolicy;
    }

    /**
     * Obtain the configuration to connect to a Permissions Client.
     * @return  PermissionsClientConfig
     */
    public PermissionsClientConfig getPermissionsClientConfig() {
        return this.permissionsClientConfig;
    }

    public Path getSecrets() {
        return secrets;
    }

    public File getPrivateKey() {
        return privateKey;
    }

    public File getPublicKey() {
        return publicKey;
    }
    
    public Subject getRootOwner() {
        final String owner = mvp.getFirstPropertyValue(ROOT_OWNER);
        if (owner == null) {
            throw new InvalidConfigException(CavernConfig.ROOT_OWNER + " cannot be null");
        }
        Subject ret = new Subject();
        ret.getPrincipals().add(new HttpPrincipal(owner));
        
        String username = mvp.getFirstPropertyValue(ROOT_OWNER_USERNAME);
        String uidStr = mvp.getFirstPropertyValue(ROOT_OWNER_UID);
        String gidStr = mvp.getFirstPropertyValue(ROOT_OWNER_GID);
        if (username != null && uidStr != null && gidStr != null) {
            int uid = Integer.parseInt(uidStr);
            int gid = Integer.parseInt(gidStr);
            PosixPrincipal pp = new PosixPrincipal(uid);
            pp.defaultGroup = gid;
            pp.username = username;
            ret.getPrincipals().add(pp);
        } else {
            IdentityManager im = AuthenticationUtil.getIdentityManager();
            ret = im.augment(ret);
        }
        return ret;
    }

    /**
     * Obtain the QuotaPlugin class instance.
     * @return  QuotaPlugin implementation, or NoQuotaPlugin instance if none set.
     */
    public QuotaPlugin getQuotaPlugin() {
        String cname = mvp.getFirstPropertyValue(CavernConfig.QUOTA_PLUGIN_IMPLEMENTATION);
        if (!StringUtil.hasText(cname)) {
            log.debug("getQuotaPlugin: defaulting to NoQuotaPlugin");
            return CavernConfig.loadPlugin(NoQuotaPlugin.class.getName());
        } else {
            return CavernConfig.loadPlugin(QuotaPlugin.class.getPackage().getName() + "." + cname);
        }
    }

    /**
     * TODO: Generify this?  Storage Inventory uses a plugin loader as well, which this duplicates.
     * TODO: jenkinsd 2024.05.14
     *
     * <p>Load and instantiate an instance of the specified Java concrete class.
     *
     * <p>It assumes that the requested Class contains a constructor with an argument length matching the length of
     * the provided constructorArgs.  No argument type checking is performed.
     *
     * @param <T>             Class type of the instantiated class
     * @param implementationClassName   Class name to create
     * @param constructorArgs The constructor arguments
     * @return configured implementation of the interface
     *
     * @throws IllegalStateException if an instance cannot be created
     */
    @SuppressWarnings("unchecked")
    public static <T> T loadPlugin(final String implementationClassName, final Object... constructorArgs)
            throws IllegalStateException {
        if (implementationClassName == null) {
            throw new IllegalStateException("Implementation class name cannot be null.");
        }
        try {
            Class<?> c = Class.forName(implementationClassName);
            for (final Constructor<?> constructor : c.getDeclaredConstructors()) {
                if (constructor.getParameterCount() == constructorArgs.length) {
                    return (T) constructor.newInstance(constructorArgs);
                }
            }
            throw new IllegalStateException("No matching constructor found.");
        } catch (ClassNotFoundException ex) {
            throw new IllegalStateException("CONFIG: " + implementationClassName + " implementation not found in classpath: " + implementationClassName,
                                            ex);
        } catch (InstantiationException ex) {
            throw new IllegalStateException(
                    "CONFIG: " + implementationClassName + " implementation " + implementationClassName + " does not have a matching constructor", ex);
        } catch (InvocationTargetException ex) {
            Throwable cause = ex.getCause();
            if (cause != null) { // it has to be, but just to be safe
                throw new IllegalStateException("CONFIG: " + implementationClassName + " init failed: " + cause.getMessage(), cause);
            }
            throw new IllegalStateException("CONFIG: " + implementationClassName + " init failed: " + ex.getMessage(), ex);
        } catch (IllegalAccessException ex) {
            throw new IllegalStateException("CONFIG: failed to instantiate " + implementationClassName, ex);
        }
    }

    // for non-mandatory prop use
    public MultiValuedProperties getProperties() {
        return mvp;
    }

    private boolean checkProperty(MultiValuedProperties properties, StringBuilder sb,
                                         String key, boolean required) {
        boolean ok = true;
        String value = properties.getFirstPropertyValue(key);
        if (value == null && !required) {
            return false;
        }
        sb.append("\n\t").append(key).append(" - ");
        if (value == null) {
            sb.append("MISSING");
            ok = false;
        } else {
            sb.append("OK");
        }
        sb.append("\n");
        return ok;
    }

}
