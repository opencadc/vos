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
************************************************************************
 */

package org.opencadc.cavern.nodes;

import ca.nrc.cadc.auth.PosixPrincipal;
import ca.nrc.cadc.date.DateUtil;
import ca.nrc.cadc.io.ResourceIterator;
import ca.nrc.cadc.net.ResourceAlreadyExistsException;
import ca.nrc.cadc.net.ResourceNotFoundException;
import java.io.IOException;
import java.io.OutputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.DirectoryStream;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.FileVisitResult;
import java.nio.file.FileVisitor;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileTime;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFileAttributes;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.text.DateFormat;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import javax.security.auth.Subject;
import org.apache.log4j.Logger;
import org.opencadc.auth.PosixGroup;
import org.opencadc.util.fs.AclCommandExecutor;
import org.opencadc.util.fs.ExtendedFileAttributes;
import org.opencadc.vospace.ContainerNode;
import org.opencadc.vospace.DataNode;
import org.opencadc.vospace.LinkNode;
import org.opencadc.vospace.Node;
import org.opencadc.vospace.NodeProperty;
import org.opencadc.vospace.VOS;
import org.opencadc.vospace.VOSURI;
import org.opencadc.vospace.server.PathResolver;
import org.opencadc.vospace.server.auth.VOSpaceAuthorizer;

/**
 * Utility methods for interacting with nodes. This is now like a DAO class
 * that is instantiated for short term use so it provides thread safety for the
 * FileSystemNodePersistence methods.
 *
 * @author pdowler
 */
class NodeUtil {

    private static final Logger log = Logger.getLogger(NodeUtil.class);
    
    // set of node properties that are stored in some special way 
    // and *not* as extended attributes
    private static final Set<URI> FILESYSTEM_PROPS = new HashSet<>(
        Arrays.asList(
            VOS.PROPERTY_URI_AVAILABLESPACE,
            VOS.PROPERTY_URI_CONTENTLENGTH,
            VOS.PROPERTY_URI_CONTENTDATE,
            VOS.PROPERTY_URI_CREATOR,
            VOS.PROPERTY_URI_DATE,
            VOS.PROPERTY_URI_GROUPREAD,
            VOS.PROPERTY_URI_GROUPWRITE,
            VOS.PROPERTY_URI_INHERIT_PERMISSIONS, // presence of default ACLs
            VOS.PROPERTY_URI_ISLOCKED, // but not supported
            VOS.PROPERTY_URI_ISPUBLIC,
            VOS.PROPERTY_URI_QUOTA
        )
    );

    private final Path root;
    private final VOSURI rootURI;
    private final GroupCache groupCache;
    private final QuotaPlugin quotaImpl;
    
    public NodeUtil(Path root, VOSURI rootURI, GroupCache groupCache, QuotaPlugin quotaImpl) {
        this.root = root;
        this.rootURI = rootURI;
        this.groupCache = groupCache;
        this.quotaImpl = quotaImpl;
    }
    
    /**
     * Determine if two container nodes are the same. This is used
     * to identify allocation nodes
     * @param c1 a container
     * @param c2 a container
     * @return true if they are the same node
     */
    public static boolean absoluteEquals(ContainerNode c1, ContainerNode c2) {
        // note: cavern does not use/preserve Node.id except for root
        if (!c1.getName().equals(c2.getName())) {
            return false;
        }
        // same name, check parents
        if (c1.parent == null && c2.parent == null) {
            // both root
            return true;
        }
        if (c1.parent == null || c2.parent == null) {
            // one is root
            return false;
        }
        return absoluteEquals(c1.parent, c2.parent);
    }

    public static Path nodeToPath(Path root, VOSURI uri) {
        assertNotNull("root", root);
        assertNotNull("uri", uri);
        log.debug("[nodeToPath] root: " + root + " uri: " + uri);

        String nodePath = uri.getPath();
        if (nodePath.startsWith("/")) {
            nodePath = nodePath.substring(1);
        }
        Path np = root.resolve(nodePath);
        log.debug("[nodeToPath] path: " + uri + " -> " + np);
        return np;
    }

    public VOSURI pathToURI(Path root, Path p) {
        Path tp = root.relativize(p);
        return new VOSURI(URI.create(rootURI.getScheme() + "://"
                + rootURI.getAuthority() + "/" + tp.toFile().getPath()));
    }

    // put node, create if necessary
    public void put(Node node, VOSURI uri)
            throws IOException, InterruptedException {
        Path np = nodeToPath(root, uri);
        log.debug("[put] path: " + node + " -> " + np);

        PosixPrincipal owner = (PosixPrincipal) node.ownerID;
        log.debug("posix owner: " + owner.getUidNumber() + ":" + owner.defaultGroup);
        assertNotNull("owner", owner);
        Integer group = getDefaultGroup(owner);
        assertNotNull("group", group);

        Path ret = null;
        Set<PosixFilePermission> perms = new HashSet<>();
        perms.add(PosixFilePermission.OWNER_READ);
        perms.add(PosixFilePermission.OWNER_WRITE);
        perms.add(PosixFilePermission.GROUP_READ);
        perms.add(PosixFilePermission.GROUP_WRITE);
        if (!Files.exists(np, LinkOption.NOFOLLOW_LINKS)) {
            // sticky public aka OTHER_READ??
            if (node instanceof ContainerNode) {
                log.debug("[create] dir: " + np);
                perms.add(PosixFilePermission.OWNER_EXECUTE);
                perms.add(PosixFilePermission.GROUP_EXECUTE);
                // sticky public aka OTHER_EXECUTE??
                ret = Files.createDirectory(np, PosixFilePermissions.asFileAttribute(perms));
            } else if (node instanceof DataNode) {
                log.debug("[create] file: " + np);
                ret = Files.createFile(np, PosixFilePermissions.asFileAttribute(perms));
            } else if (node instanceof LinkNode) {
                log.debug("[create] link: " + np);
                LinkNode ln = (LinkNode) node;
                URI target = ln.getTarget();
                if ("file".equals(target.getScheme())) {
                    // link to external filesystem object
                    String path = target.getPath();
                    log.debug("[create] external link: " + np + "\ntarget: " + target + "\nabs: " + path);
                    ret = Files.createSymbolicLink(np, root.getFileSystem().getPath(path));
                } else {
                    String targPath = ln.getTarget().getPath().substring(1);
                    Path absPath = root.resolve(targPath);
                    Path rel = np.getParent().relativize(absPath);
                    log.debug("[create] link: " + np + "\ntarget: " + targPath
                            + "\nabs: " + absPath + "\nrel: " + rel);
                    ret = Files.createSymbolicLink(np, rel);
                }
            } else {
                throw new UnsupportedOperationException(
                        "unexpected node type: " + node.getClass().getName());
            }
        } else {
            ret = np;
        }

        try {
            log.debug("[put] set owner: " + owner.getUidNumber() + ":" + group);
            setPosixOwnerGroup(ret, owner.getUidNumber(), group);
            setNodeProperties(ret, node);
        } catch (IOException ex) {
            log.debug("CREATE FAIL", ex);
            Files.delete(ret);
            throw new UnsupportedOperationException("failed to put " + node.getClass().getSimpleName()
                    + " " + node.getName(), ex);
        }
    }
    
    public static void setPosixOwnerGroup(Path p, Integer owner, Integer group) throws IOException {
        if (owner == null || group == null) {
            throw new RuntimeException("BUG: owner or default group cannot be null: " + owner + " + " + group);
        }
        PosixFileAttributeView pv = Files.getFileAttributeView(p,
                PosixFileAttributeView.class, LinkOption.NOFOLLOW_LINKS);
        try {
            Files.setAttribute(p, "unix:uid", owner, LinkOption.NOFOLLOW_LINKS);
            Files.setAttribute(p, "unix:gid", group, LinkOption.NOFOLLOW_LINKS);
        } catch (IOException ex) {
            throw new RuntimeException("failed to set owner/group: " + p, ex);
        }
    }

    private void setNodeProperties(Path path, Node node) throws IOException, InterruptedException {
        log.debug("setNodeProperties: " + node);
        // update action in library handles the merge
        // clear existing
        Map<String,String> cur = ExtendedFileAttributes.getAttributes(path);
        for (Map.Entry<String,String> me : cur.entrySet()) {
            ExtendedFileAttributes.setFileAttribute(path, me.getKey(), null);
        }
        if (node instanceof LinkNode) {
            if (node.getProperties().isEmpty()) {
                return;
            } else {
                // xattrs and ACLs cannot be assigned to symlinks
                throw new IllegalArgumentException("cannot assign properties to LinkNode");
            }
        }

        for (NodeProperty prop : node.getProperties()) {
            if (!FILESYSTEM_PROPS.contains(prop.getKey())) {
                ExtendedFileAttributes.setFileAttribute(path, prop.getKey().toASCIIString(), prop.getValue());
            }
        }
        
        NodeProperty prop = node.getProperty(VOS.PROPERTY_URI_QUOTA);
        if (prop != null) {
            if (prop.isMarkedForDeletion()) {
                quotaImpl.setQuota(path, null);
                node.getProperties().remove(prop);
            } else {
                try {
                    Long quota = Long.valueOf(prop.getValue());
                    quotaImpl.setQuota(path, quota);
                    Long actual = quotaImpl.getQuota(path);
                    if (actual != null) {
                        prop.setValue(actual.toString());
                    } else {
                        node.getProperties().remove(prop);
                    }
                } catch (NumberFormatException ex) {
                    throw new IllegalArgumentException("invalid quota: " + prop.getValue(), ex);
                }
            }
            
        }

        final boolean isDir = (node instanceof ContainerNode);
        boolean inherit = false;
        if (isDir) {
            ContainerNode cn = (ContainerNode) node;
            if (cn.clearInheritPermissions) {
                inherit = false;
            } else {
                inherit = cn.inheritPermissions;
            }
        }

        // remaining 
        final AclCommandExecutor acl = new AclCommandExecutor(path, isDir);

        // important: the calling library is responsible for merging changes into the current
        // state of the node, so this is now just setting what is supplied with minor optimization
        // to avoid unecessary exec

        final Set<Integer> roGIDs = new TreeSet<>();
        try {
            List<PosixGroup> pgs = groupCache.getFromGroupCache(node.getReadOnlyGroup());
            // TODO: check if any input groups were not resolved/acceptable and do what??
            for (PosixGroup pg : pgs) {
                roGIDs.add(pg.getGID());
            }
        } catch (ResourceNotFoundException | ResourceAlreadyExistsException ex) {
            throw new RuntimeException("failed to map GroupURI(s) to numeric GID(s): " + ex.toString(), ex);
        }
        Set<Integer> curGID = acl.getReadOnlyACL();
        log.debug("cur ro: " + curGID);
        final boolean changeRO = !roGIDs.equals(curGID);

        final Set<Integer> rwGIDs = new TreeSet<>();
        try {
            List<PosixGroup> pgs = groupCache.getFromGroupCache(node.getReadWriteGroup());
            // TODO: check if any input groups were not resolved/acceptable and do what??
            for (PosixGroup pg : pgs) {
                rwGIDs.add(pg.getGID());
            }
        } catch (ResourceNotFoundException | ResourceAlreadyExistsException ex) {
            throw new RuntimeException("failed to map GroupURI(s) to numeric GID(s): "
                    + ex.toString(), ex);
        }

        curGID = acl.getReadWriteACL();
        log.debug("cur rw: " + curGID);
        boolean changeRW = !rwGIDs.equals(curGID);

        boolean changePublic = false;
        boolean worldReadable = false;
        PosixFileAttributeView pv = Files.getFileAttributeView(path,
            PosixFileAttributeView.class, LinkOption.NOFOLLOW_LINKS);
        Set<PosixFilePermission> perms = pv.readAttributes().permissions(); // current perms
        if (node.isPublic != null && node.isPublic) {
            worldReadable = true;
            if (!perms.contains(PosixFilePermission.OTHERS_READ)) {
                changePublic = true;
            }
        } else if (node.clearIsPublic || (node.isPublic != null && !node.isPublic)) {
            worldReadable = false;
            if (perms.contains(PosixFilePermission.OTHERS_READ)) {
                changePublic = true;
            }
        } else {
            // null -> unchanged
            worldReadable = perms.contains(PosixFilePermission.OTHERS_READ);
            changePublic = false;
        }

        if (changeRO || changeRW || changePublic) {
            log.debug("set ACL: public=" + worldReadable + " ro=" + roGIDs + " rw=" + rwGIDs);
            acl.setACL(worldReadable, roGIDs, rwGIDs);
        }

        if (isDir) {
            if (inherit) {
                log.debug("set default ACL: public=" + worldReadable + " ro=" + roGIDs + " rw=" + rwGIDs);
                acl.setACL(worldReadable, roGIDs, rwGIDs, true);
            } else if (!inherit) {
                log.debug("clear default ACL: public=" + worldReadable);
                acl.clearDefaultACL();
            } // else: leave it alone
        }

        log.debug("final ro: " + acl.getReadOnlyACL());
        log.debug("final rw: " + acl.getReadWriteACL());
    }

    public Node get(ContainerNode parent, String name) 
            throws IOException, InterruptedException {
        // resolve parent path from root
        LinkedList<String> nodeNames = new LinkedList<>();
        ContainerNode cur = parent;
        while (cur != null) {
            if (cur.parent != null) {
                // not root
                nodeNames.add(cur.getName());
            }
            cur = cur.parent;
        }
        Path parentPath = root;
        Iterator<String> comp = nodeNames.descendingIterator();
        while (comp.hasNext()) {
            String n = comp.next();
            parentPath = parentPath.resolve(n);
        }
        
        // TODO: above would have been easier if we could store Path in a previously returned Node
        
        Path np = parentPath.resolve(name);
        if (np == null) {
            return null;
        }
        
        return pathToNode(np);
    }
    
    /**
     * Move a node to a destination container, optionally with a new name.
     *
     * <p>The move is a rename(2), which is atomic and preserves everything. A rename fails with
     * EXDEV when the source and destination are in different file systems: different mounts,
     * and also different CephFS quota realms, i.e. moving between two allocations that have a quota.
     * In that case the node is copied with everything preserved (see TreeCopier) and the source
     * is deleted only after the whole copy succeeded, so a failure never loses data: a failed
     * copy is rolled back and the source is left untouched.
     *
     * @param source the node to move
     * @param destDir the destination container
     * @param owner the caller; becomes the owner of the moved node (not of its descendants)
     * @param destName new name, null to keep the source name
     * @throws IOException if the move fails
     */
    public void move(VOSURI source, VOSURI destDir, PosixPrincipal owner, String destName) throws IOException {
        Path sourcePath = nodeToPath(root, source);
        if (destName == null) {
            destName = source.getName(); // no rename
        }
        VOSURI destWithName = new VOSURI(URI.create(destDir.toString() + "/" + destName));
        Path destPath = nodeToPath(root, destWithName);
        log.debug("atomic move: " + sourcePath + " -> " + destPath);
        try {
            Files.move(sourcePath, destPath, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException ex) {
            log.info("atomic move not supported (" + ex.getReason() + "): copy and delete " + sourcePath + " -> " + destPath);
            moveByCopy(sourcePath, destPath);
        }

        Integer group = getDefaultGroup(owner);
        setPosixOwnerGroup(destPath, owner.getUidNumber(), group);
    }

    // move fallback: lossless copy, then delete the source tree
    void moveByCopy(Path sourcePath, Path destPath) throws IOException {
        TreeCopier tc = new TreeCopier(sourcePath, destPath, null, null);
        tc.copy(); // rolls back and rethrows on failure: the source is still complete
        try {
            deleteTree(sourcePath);
        } catch (IOException ex) {
            // the destination is complete so no data is lost, but the caller has to know that
            // part of the source is still there (e.g. a file held open over NFS)
            throw new IOException("moved " + sourcePath.getFileName() + " but failed to remove the source: " + ex, ex);
        }
    }

    /**
     * Copy a node to a destination container (VOSpace copyNode). A container is copied
     * recursively. Every copied node is created as if it had been newly created in the
     * destination by the caller (see TreeCopier for the exact rules); the source is not
     * modified. If the copy fails, everything created so far is removed.
     *
     * @param source the node to copy
     * @param destDir the destination container
     * @param owner the caller; becomes the owner of all copied nodes
     * @param destName name of the copy, null to keep the source name
     * @throws IOException if the copy fails; see isQuotaExceeded() for quota failures
     */
    public void copy(VOSURI source, VOSURI destDir, PosixPrincipal owner, String destName) throws IOException {
        Integer group = getDefaultGroup(owner);
        assertNotNull("group", group);
        if (destName == null) {
            destName = source.getName();
        }
        Path sourcePath = nodeToPath(root, source);
        VOSURI destWithName = new VOSURI(URI.create(destDir.toString() + "/" + destName));
        Path destPath = nodeToPath(root, destWithName);
        log.debug("copy: " + sourcePath + " -> " + destPath);
        TreeCopier tc = new TreeCopier(sourcePath, destPath, owner.getUidNumber(), group);
        tc.copy();
    }

    /**
     * Check if a write failed because a quota (or the file system) is full. CephFS and
     * ext4 quotas fail with EDQUOT ("Disk quota exceeded"); XFS project quotas fail with
     * ENOSPC ("No space left on device").
     *
     * @param ex the failure
     * @return true if ex or one of its causes is a quota or out-of-space failure
     */
    public static boolean isQuotaExceeded(Throwable ex) {
        for (Throwable t = ex; t != null; t = t.getCause()) {
            String msg = t.getMessage();
            if (msg != null) {
                String lc = msg.toLowerCase();
                if (lc.contains("quota") || lc.contains("no space left on device")) {
                    return true;
                }
            }
        }
        return false;
    }

    // delete a tree without following links; children before parents
    static void deleteTree(Path path) throws IOException {
        Files.walkFileTree(path, new SimpleFileVisitor<Path>() {
            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                Files.delete(file);
                return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult postVisitDirectory(Path dir, IOException ex) throws IOException {
                if (ex != null) {
                    throw ex;
                }
                Files.delete(dir);
                return FileVisitResult.CONTINUE;
            }
        });
    }

    Node pathToNode(Path p)
            throws IOException, InterruptedException, NoSuchFileException {
        boolean getAttrs = System.getProperty(NodeUtil.class.getName() + ".disable-get-attrs") == null;
        return pathToNode(p, getAttrs);
    }
    
    // getAttrs == false needed in MountedContainerTest
    Node pathToNode(Path p, boolean getAttrs)
            throws IOException, InterruptedException, NoSuchFileException {
        Node ret = null;
        if (!Files.exists(p, LinkOption.NOFOLLOW_LINKS)) {
            return null;
        }
        
        //VOSURI nuri = pathToURI(root, p, rootURI);
        PosixFileAttributes attrs = Files.readAttributes(p,
                PosixFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        if (attrs.isDirectory()) {
            ContainerNode cn = new ContainerNode(p.getFileName().toString());
            cn.bytesUsed = quotaImpl.getBytesUsed(p);
            ret = cn;
        } else if (attrs.isRegularFile()) {
            DataNode dn = new DataNode(p.getFileName().toString());
            dn.bytesUsed = attrs.size();
            ret = dn;
        } else if (attrs.isSymbolicLink()) {
            Path tp = Files.readSymbolicLink(p);
            Path abs = p.getParent().resolve(tp);
            Path rel = root.relativize(abs);
            log.debug("[pathToNode] link: " +  p + "\ntarget: " + tp
                + "\nabs: " + abs
                + "\nrel: " + rel);
            if (!abs.startsWith(root)) {
                // absolute link to an additional mounted filesystem (double slash: omit host from URI)
                URI turi = URI.create("file://" + abs.toString());
                log.debug("[pathToNode] link: " + abs + " -> " + turi);
                ret = new LinkNode(p.getFileName().toString(), turi);
            } else if (!rel.startsWith("..")) {
                // link inside vos filesystem
                URI turi = URI.create(rootURI.getScheme() + "://"
                    + rootURI.getAuthority() + "/" + rel.toString());
                log.debug("[pathToNode] link: " + abs + " -> " + turi);
                ret = new LinkNode(p.getFileName().toString(), turi);
            } else {
                // relative link to target outside the vos filesystem
                URI turi = URI.create("file://" + tp.toString());
                log.debug("[pathToNode] external relative link: " + abs + " -> " + turi);
                ret = new LinkNode(p.getFileName().toString(), turi);
            }
        } else {
            throw new IllegalStateException(
                    "found unexpected file system object: " + p);
        }
        
        // note: the above PosixFileAttributes attrs.owner() returns the numeric uid *iff* the system
        // cannot resolve it to a name - correct use would depend on how the system was configured
        // this does not depend on external system config:
        Integer owner = (Integer) Files.getAttribute(p, "unix:uid", LinkOption.NOFOLLOW_LINKS);
        PosixPrincipal op = new PosixPrincipal(owner);
        Subject osub = new Subject(false, new TreeSet<>(), new TreeSet<>(), new TreeSet<>());
        osub.getPrincipals().add(op);
        // NodePersistence will reconstruct full subject
        ret.ownerID = op;
        
        DateFormat df = DateUtil.getDateFormat(DateUtil.IVOA_DATE_FORMAT, DateUtil.UTC);
        //Date created = new Date(attrs.creationTime().toMillis());
        //Date accessed = new Date(attrs.lastAccessTime().toMillis());
        Date modified = new Date(attrs.lastModifiedTime().toMillis());
        //ret.getProperties().add(new
        //    NodeProperty(VOS.PROPERTY_URI_CREATION_DATE, df.format(created)));
        //ret.getProperties().add(new
        //    NodeProperty(VOS.PROPERTY_URI_ACCESS_DATE, df.format(accessed)));
        //ret.getProperties().add(new
        //    NodeProperty(VOS.PROPERTY_URI_MODIFIED_DATE, df.format(modified)));
        ret.getProperties().add(new NodeProperty(VOS.PROPERTY_URI_DATE, df.format(modified)));
        
        if (getAttrs && !attrs.isSymbolicLink()) {
            Map<String,String> uda = ExtendedFileAttributes.getAttributes(p); // no namespace: user attrs
            for (Map.Entry<String,String> me : uda.entrySet()) {
                try {
                    URI pk = new URI(me.getKey());
                    log.debug("found prop: " + pk + " = " + me.getValue());
                    // check if this prop should not be set and fix
                    // could happen is user set it manually or it was not in the restructed set
                    // in a previous version
                    if (FILESYSTEM_PROPS.contains(pk)) {
                        ExtendedFileAttributes.setFileAttribute(p, pk.toASCIIString(), null);
                        log.debug("removed bogus user prop: " + pk.toASCIIString() + " from " + p);
                    } else {
                        ret.getProperties().add(new NodeProperty(pk, me.getValue()));
                    }
                } catch (URISyntaxException ex) {
                    // users can set attrs in a mounted filesystem so this obviously is not
                    // a great solution to this fail
                    throw new RuntimeException("BUG: invalid attribute key: " + me.getKey(), ex);
                }
            }
            
            Long quota = quotaImpl.getQuota(p);
            if (quota != null) {
                ret.getProperties().add(new NodeProperty(VOS.PROPERTY_URI_QUOTA, quota.toString()));
            }
            
            boolean isDir = (ret instanceof ContainerNode);
            AclCommandExecutor acl = new AclCommandExecutor(p, isDir);
            
            // check for default ACLs aka inheritPermissions
            if (ret instanceof ContainerNode) {
                ContainerNode cn = (ContainerNode) ret;
                // check for inconsistency with default ACLs
                Set<Integer> dro = acl.getReadOnlyACL(true);
                Set<Integer> drw = acl.getReadWriteACL(true);
                cn.inheritPermissions = !dro.isEmpty() || !drw.isEmpty();
                log.debug("default ACLs imply inheritPermissions==" + cn.inheritPermissions);
            }
            
            // TODO: could collect all gids from read-only and read-write and prime the gid cache in 1 call instead of 2
            Set<Integer> rogids = acl.getReadOnlyACL();
            if (!rogids.isEmpty()) {
                try {
                    List<PosixGroup> pgs = groupCache.getFromGidCache(rogids);
                    log.debug("\tmapped ro: " + rogids.size() + " gid -> " + pgs.size() + " PosixGroup");
                    for (PosixGroup pg : pgs) {
                        log.debug("\tro: " + pg.getGID() + " aka " + pg.getGroupURI());
                        ret.getReadOnlyGroup().add(pg.getGroupURI());
                    }
                } catch (ResourceNotFoundException | ResourceAlreadyExistsException ex) {
                    throw new RuntimeException("failed to map numeric GID(s) to GroupURI(s): " + ex.toString(), ex);
                }
            }
            
            Set<Integer> rwgids = acl.getReadWriteACL();
            if (!rwgids.isEmpty()) {
                try {
                    List<PosixGroup> pgs = groupCache.getFromGidCache(rwgids);
                    log.debug("\tmapped rw: " + rwgids.size() + " gid -> " + pgs.size() + " PosixGroup");
                    for (PosixGroup pg : pgs) {
                        log.debug("\trw: " + pg.getGID() + " aka " + pg.getGroupURI());
                        ret.getReadWriteGroup().add(pg.getGroupURI());
                    }
                } catch (ResourceNotFoundException | ResourceAlreadyExistsException ex) {
                    throw new RuntimeException("failed to map numeric GID(s) to GroupURI(s): " + ex.toString(), ex);
                }
            }
        }

        ret.isPublic = false;
        for (PosixFilePermission pfp : attrs.permissions()) {
            log.debug("posix perm: " + pfp);
            if (PosixFilePermission.OTHERS_READ.equals(pfp)) {
                ret.isPublic = true;
            }
        }
        
        return ret;
    }

    public void delete(VOSURI uri) throws IOException {
        Path p = nodeToPath(root, uri);
        Files.delete(p);
    }
    
    /**
     * Recursive copy of a file system tree, used by copy() and by the move() fallback.
     *
     * <p>Rules common to both modes:
     * <ul>
     * <li>Symbolic links are never followed: a LinkNode is copied as a link, never as the data or
     *     tree it points to (following links could copy data the caller cannot read, or loop).</li>
     * <li>Errors are never skipped: the first failure stops the walk, everything created so far is
     *     removed, and the failure is rethrown. The destination must not exist.</li>
     * <li>Node properties (user extended attributes) are copied. Quotas (ceph.* attributes) are not:
     *     a copy of an allocation is a plain folder inside the destination allocation.</li>
     * <li>The size of every copied file is checked against the source.</li>
     * </ul>
     *
     * <p>Preserve mode (move fallback, uid == null): the result is what rename(2) would give:
     * owner, group, permissions (isPublic), access and default ACLs (groups, inheritPermissions),
     * timestamps, and link targets as they are.
     *
     * <p>Copy mode (copyNode): every node is created the way CreateNodeAction and put() create a
     * new node in the destination: owned by the caller and their default group, with the default
     * permissions of put(), the current time, and the groups and public flag inherited from the
     * destination parent if (and only if) it has inheritPermissions. A relative link is re-anchored
     * so the copy points at the same node as the source link (a LinkNode target is a URI, it does not
     * change when the link is copied).
     */
    private static class TreeCopier extends SimpleFileVisitor<Path> {
        private static final Set<PosixFilePermission> DIR_PERMS = PosixFilePermissions.fromString("rwxrwx---");
        private static final Set<PosixFilePermission> FILE_PERMS = PosixFilePermissions.fromString("rw-rw----");

        private final Path sourceDir;
        private final Path destDir;
        private final Integer uid; // null: preserve mode
        private final Integer gid;
        private final boolean preserve;

        // created paths in creation order, for rollback
        private final List<Path> created = new ArrayList<>();
        // copy mode: permissions a new child of each destination directory inherits
        private final Map<Path, InheritedPermissions> inheritCache = new HashMap<>();

        /**
         * @param source source node path (file, directory or link)
         * @param dest destination path, must not exist
         * @param uid owner of the copy, null to preserve the source owner and everything else
         * @param gid group of the copy, ignored when uid is null
         */
        TreeCopier(Path source, Path dest, Integer uid, Integer gid) {
            this.sourceDir = source;
            this.destDir = dest;
            this.uid = uid;
            this.gid = gid;
            this.preserve = (uid == null);
        }

        void copy() throws IOException {
            if (Files.exists(destDir, LinkOption.NOFOLLOW_LINKS)) {
                // checked here so that rollback can never remove something it did not create
                throw new FileAlreadyExistsException(destDir.toString());
            }
            try {
                // no FOLLOW_LINKS option: links are passed to visitFile, not walked into
                Files.walkFileTree(sourceDir, this);
            } catch (IOException | RuntimeException ex) {
                log.debug("copy failed: " + sourceDir + " -> " + destDir + " -- rollback " + created.size() + " path(s)");
                rollback();
                throw ex;
            }
        }

        private Path target(Path p) {
            return destDir.resolve(sourceDir.relativize(p).toString());
        }

        @Override
        public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) throws IOException {
            Path t = target(dir);
            log.debug("copy: directory " + dir + " -> " + t);
            created.add(t);
            if (preserve) {
                // creates an empty directory with the same mode and times
                Files.copy(dir, t, StandardCopyOption.COPY_ATTRIBUTES, LinkOption.NOFOLLOW_LINKS);
            } else {
                Files.createDirectory(t, PosixFilePermissions.asFileAttribute(DIR_PERMS));
            }
            copyMetadata(dir, t, true);
            return FileVisitResult.CONTINUE;
        }

        @Override
        public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
            Path t = target(file);
            if (attrs.isSymbolicLink()) {
                log.debug("copy: link " + file + " -> " + t);
                created.add(t);
                copyLink(file, t);
                setOwner(file, t);
                // xattrs and ACLs cannot be assigned to symlinks
                return FileVisitResult.CONTINUE;
            }
            if (!attrs.isRegularFile()) {
                // fifo, socket, device: cannot be created through the VOSpace API
                throw new IOException("unsupported file type: " + file);
            }
            log.debug("copy: file " + file + " -> " + t);
            created.add(t);
            if (preserve) {
                Files.copy(file, t, StandardCopyOption.COPY_ATTRIBUTES, LinkOption.NOFOLLOW_LINKS);
            } else {
                // create like put() does, then write the bytes into it
                Files.createFile(t, PosixFilePermissions.asFileAttribute(FILE_PERMS));
                try (OutputStream out = Files.newOutputStream(t)) {
                    Files.copy(file, out);
                }
            }
            long expected = attrs.size();
            long actual = Files.size(t);
            if (actual != expected) {
                throw new IOException("size mismatch after copy: " + t + " expected " + expected + " found " + actual);
            }
            copyMetadata(file, t, false);
            return FileVisitResult.CONTINUE;
        }

        @Override
        public FileVisitResult visitFileFailed(Path file, IOException ex) throws IOException {
            // never skip an unreadable entry: that would silently produce an incomplete copy
            throw ex;
        }

        @Override
        public FileVisitResult postVisitDirectory(Path dir, IOException ex) throws IOException {
            if (ex != null) {
                throw ex;
            }
            if (preserve) {
                // adding the children changed the directory times: restore them
                Files.setLastModifiedTime(target(dir), Files.getLastModifiedTime(dir, LinkOption.NOFOLLOW_LINKS));
            }
            return FileVisitResult.CONTINUE;
        }

        private void copyLink(Path link, Path t) throws IOException {
            Path linkTarget = Files.readSymbolicLink(link);
            Path newTarget = linkTarget;
            if (!preserve && !linkTarget.isAbsolute()) {
                // relative to the directory of the link: point at the same file from the new location
                Path abs = link.getParent().resolve(linkTarget).normalize();
                newTarget = t.getParent().relativize(abs);
            }
            log.debug("copy: link target " + linkTarget + " -> " + newTarget);
            Files.createSymbolicLink(t, newTarget);
        }

        private void setOwner(Path src, Path t) throws IOException {
            if (preserve) {
                Integer u = (Integer) Files.getAttribute(src, "unix:uid", LinkOption.NOFOLLOW_LINKS);
                Integer g = (Integer) Files.getAttribute(src, "unix:gid", LinkOption.NOFOLLOW_LINKS);
                setPosixOwnerGroup(t, u, g);
            } else {
                setPosixOwnerGroup(t, uid, gid);
            }
        }

        private void copyMetadata(Path src, Path t, boolean isDir) throws IOException {
            setOwner(src, t);

            // node properties; the user namespace never contains the ceph.* quota attributes
            // or the system.posix_acl_* attributes
            for (Map.Entry<String, String> me : ExtendedFileAttributes.getAttributes(src).entrySet()) {
                ExtendedFileAttributes.setFileAttribute(t, me.getKey(), me.getValue());
            }

            if (preserve) {
                copyACLs(src, t, isDir);
            } else {
                applyInheritedPermissions(t, isDir);
            }
        }

        // preserve mode: same access ACL, and same default ACL for a directory
        private void copyACLs(Path src, Path t, boolean isDir) throws IOException {
            final boolean worldReadable = Files.getPosixFilePermissions(src, LinkOption.NOFOLLOW_LINKS)
                    .contains(PosixFilePermission.OTHERS_READ);
            AclCommandExecutor sacl = new AclCommandExecutor(src, isDir);
            AclCommandExecutor tacl = new AclCommandExecutor(t, isDir);
            Set<Integer> ro = sacl.getReadOnlyACL();
            Set<Integer> rw = sacl.getReadWriteACL();
            if (!ro.isEmpty() || !rw.isEmpty()) {
                tacl.setACL(worldReadable, ro, rw);
            }
            if (isDir) {
                Set<Integer> dro = sacl.getReadOnlyACL(true);
                Set<Integer> drw = sacl.getReadWriteACL(true);
                if (!dro.isEmpty() || !drw.isEmpty()) {
                    tacl.setACL(worldReadable, dro, drw, true);
                }
            }
        }

        // copy mode: the inheritance rule of CreateNodeAction, written the way put() writes it
        private void applyInheritedPermissions(Path t, boolean isDir) throws IOException {
            InheritedPermissions ip = getInheritedPermissions(t.getParent());
            if (!ip.inherit) {
                // private node without group ACLs: nothing to do since the parent has no default ACL
                return;
            }
            AclCommandExecutor acl = new AclCommandExecutor(t, isDir);
            acl.setACL(ip.isPublic, ip.readOnly, ip.readWrite);
            if (isDir) {
                // a new container inherits inheritPermissions
                acl.setACL(ip.isPublic, ip.readOnly, ip.readWrite, true);
            }
        }

        private InheritedPermissions getInheritedPermissions(Path dir) throws IOException {
            InheritedPermissions ret = inheritCache.get(dir);
            if (ret == null) {
                // same definition as pathToNode(): non-empty default ACL means inheritPermissions
                AclCommandExecutor acl = new AclCommandExecutor(dir, true);
                boolean inherit = !acl.getReadOnlyACL(true).isEmpty() || !acl.getReadWriteACL(true).isEmpty();
                if (inherit) {
                    boolean isPublic = Files.getPosixFilePermissions(dir, LinkOption.NOFOLLOW_LINKS)
                            .contains(PosixFilePermission.OTHERS_READ);
                    ret = new InheritedPermissions(true, isPublic, acl.getReadOnlyACL(), acl.getReadWriteACL());
                } else {
                    ret = new InheritedPermissions(false, false, Collections.emptySet(), Collections.emptySet());
                }
                inheritCache.put(dir, ret);
            }
            return ret;
        }

        // remove created paths, newest first so children go before their parents
        private void rollback() {
            for (int i = created.size() - 1; i >= 0; i--) {
                Path p = created.get(i);
                try {
                    Files.deleteIfExists(p);
                } catch (IOException ex) {
                    log.warn("copy rollback: failed to remove " + p + ": " + ex);
                }
            }
        }
    }

    // permissions that a new child of a directory inherits
    private static class InheritedPermissions {
        final boolean inherit;
        final boolean isPublic;
        final Set<Integer> readOnly;
        final Set<Integer> readWrite;

        InheritedPermissions(boolean inherit, boolean isPublic, Set<Integer> readOnly, Set<Integer> readWrite) {
            this.inherit = inherit;
            this.isPublic = isPublic;
            this.readOnly = readOnly;
            this.readWrite = readWrite;
        }
    }

    public ResourceIterator<Node> list(VOSURI vu) throws IOException {
        Path np = nodeToPath(root, vu);
        log.debug("[list] " + vu.getPath() + " -> " + np);
        return new NodeIterator(np);
    }

    private class NodeIterator implements ResourceIterator<Node> {
        DirectoryStream<Path> stream;
        private final Iterator<Path> content;
        
        NodeIterator(Path path) throws IOException {
            this.stream = Files.newDirectoryStream(path);
            this.content = stream.iterator();
        }
        
        @Override
        public boolean hasNext() {
            return content.hasNext();
        }

        @Override
        public Node next() {
            Path cur = content.next();
            try {
                Node ret = pathToNode(cur);
                return ret;
            } catch (IOException | InterruptedException ex) {
                throw new RuntimeException("container node listing failed", ex);
            }
        }

        @Override
        public void close() throws IOException {
            stream.close();
        }
        
    }

    // currently unused visitor with the minimal setup to call pathToNode
    private class DirectoryVisitor implements FileVisitor<Path> {

        public DirectoryVisitor() {
        }

        @Override
        public FileVisitResult preVisitDirectory(Path t,
                BasicFileAttributes bfa) throws IOException {
            log.debug("[preVisitDirectory] " + t);
            return FileVisitResult.CONTINUE;
        }

        @Override
        public FileVisitResult visitFile(Path t, BasicFileAttributes bfa)
                throws IOException {
            log.debug("[visitFile] " + t);
            //Node n = pathToNode(t);
            return FileVisitResult.CONTINUE;
        }

        @Override
        public FileVisitResult visitFileFailed(Path t, IOException ioe)
                throws IOException {
            log.debug("[list] visitFileFailed: " + t + " reason: " + ioe);
            return FileVisitResult.CONTINUE;
        }

        @Override
        public FileVisitResult postVisitDirectory(Path t, IOException ioe)
                throws IOException {
            log.debug("[postVisitDirectory] " + t);
            return FileVisitResult.CONTINUE;
        }

    }

    public static void assertNotNull(String name, Object o) {
        if (o == null) {
            throw new IllegalArgumentException(name + " cannot be null");
        }
    }
    
    //public static void setOwner(Node node, Subject s) {
    //    node.owner = s;
    //}
    
    public static PosixPrincipal getOwner(Node node) {
        if (node.ownerID != null) {
            return (PosixPrincipal) node.ownerID;
        }
        // TODO: throw??
        return null;
    }

    // temporarily assume default GID == UID
    public static Integer getDefaultGroup(PosixPrincipal user) throws IOException {
        if (user.defaultGroup != null) {
            return user.defaultGroup;
        }
        throw new RuntimeException("CONFIG or BUG: posix principal default group is null");
    }
}
