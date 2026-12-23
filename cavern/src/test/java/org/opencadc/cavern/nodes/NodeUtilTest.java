/*
************************************************************************
*******************  CANADIAN ASTRONOMY DATA CENTRE  *******************
**************  CENTRE CANADIEN DE DONNÉES ASTRONOMIQUES  **************
*
*  (c) 2023.                            (c) 2023.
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
import ca.nrc.cadc.util.Log4jInit;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.FileSystemException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.attribute.FileTime;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Arrays;
import java.util.Collections;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import org.apache.log4j.Level;
import org.apache.log4j.Logger;
import org.junit.Assert;
import org.junit.Test;
import org.opencadc.util.fs.AclCommandExecutor;
import org.opencadc.util.fs.ExtendedFileAttributes;
import org.opencadc.vospace.ContainerNode;
import org.opencadc.vospace.VOSURI;


/**
 *
 * @author pdowler
 */
public class NodeUtilTest {
    private static final Logger log = Logger.getLogger(NodeUtilTest.class);

    static {
        Log4jInit.setLevel("org.opencadc.cavern", Level.INFO);
    }

    // file system tests: user xattrs and POSIX ACLs (getfacl/setfacl) must be supported here
    static final String ROOT = "build/tmp/nodeutil-tests";
    static final String AUTHORITY = "vos://opencadc.org~cavern";

    // raw GIDs, they do not need to exist (same convention as AclCommandExecutorTest)
    static final Integer RO_GID = 123456;
    static final Integer RW_GID = 234567;

    static final String PROP = "ivo://ivoa.net/vospace/core#description";

    private final Path root;
    private final NodeUtil nodeUtil;
    private final PosixPrincipal caller;

    public NodeUtilTest() throws IOException {
        this.root = Paths.get(ROOT).toAbsolutePath();
        Files.createDirectories(root);
        // NodeUtil copy/move do not use the group cache or the quota plugin
        this.nodeUtil = new NodeUtil(root, new VOSURI(URI.create(AUTHORITY + "/")), null, null);
        // the test runs as the owner of the test dir
        Integer uid = (Integer) Files.getAttribute(root, "unix:uid");
        Integer gid = (Integer) Files.getAttribute(root, "unix:gid");
        this.caller = new PosixPrincipal(uid);
        caller.defaultGroup = gid;
    }

    @Test
    public void testAbsoluteEquals() {
        ContainerNode root = new ContainerNode("");
        ContainerNode c1 = new ContainerNode("c1");
        c1.parent = root;
        ContainerNode c2 = new ContainerNode("c2");
        c2.parent = root;
        
        ContainerNode cc1 = new ContainerNode("c1");
        cc1.parent = c1;
        ContainerNode cc2 = new ContainerNode("c2");
        cc2.parent = c2;
        
        Assert.assertTrue(NodeUtil.absoluteEquals(root, root));
        Assert.assertTrue(NodeUtil.absoluteEquals(c1, c1));
        Assert.assertTrue(NodeUtil.absoluteEquals(c2, c2));
        Assert.assertTrue(NodeUtil.absoluteEquals(cc1, cc1));
        Assert.assertTrue(NodeUtil.absoluteEquals(cc2, cc2));
        
        Assert.assertFalse(NodeUtil.absoluteEquals(root, c1));
        Assert.assertFalse(NodeUtil.absoluteEquals(c1, root));
        
        Assert.assertFalse(NodeUtil.absoluteEquals(c1, c2));  // diff names
        Assert.assertFalse(NodeUtil.absoluteEquals(c1, cc1)); // same name, diff parents
        Assert.assertFalse(NodeUtil.absoluteEquals(c1, cc2)); // diff names, diff parents
        Assert.assertFalse(NodeUtil.absoluteEquals(c2, c1));  // flip
        Assert.assertFalse(NodeUtil.absoluteEquals(cc1, c1)); // flip
        Assert.assertFalse(NodeUtil.absoluteEquals(cc2, c1)); // flip
        
    }

    // create a unique test directory below the test root
    private Path testDir(String name) throws IOException {
        Path ret = root.resolve(name + "-" + UUID.randomUUID());
        Files.createDirectory(ret, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwxrwx---")));
        return ret;
    }

    private VOSURI toURI(Path p) {
        return new VOSURI(URI.create(AUTHORITY + "/" + root.relativize(p)));
    }

    private static Path writeFile(Path p, String content, String perms) throws IOException {
        Files.write(p, content.getBytes(StandardCharsets.UTF_8));
        Files.setPosixFilePermissions(p, PosixFilePermissions.fromString(perms));
        return p;
    }

    private static String read(Path p) throws IOException {
        return new String(Files.readAllBytes(p), StandardCharsets.UTF_8);
    }

    private static Set<PosixFilePermission> perms(Path p) throws IOException {
        return Files.getPosixFilePermissions(p, LinkOption.NOFOLLOW_LINKS);
    }

    // permissions of a node created by put() in dir: the requested mode filtered by the process umask
    private static Set<PosixFilePermission> putPerms(Path dir, boolean isDir) throws IOException {
        Path probe = dir.resolve("put-probe-" + UUID.randomUUID());
        if (isDir) {
            Files.createDirectory(probe, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwxrwx---")));
        } else {
            Files.createFile(probe, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-rw----")));
        }
        Set<PosixFilePermission> ret = perms(probe);
        Files.delete(probe);
        return ret;
    }

    @Test
    public void testCopyDataNode() throws Exception {
        Path dir = testDir("testCopyDataNode");
        Path src = writeFile(dir.resolve("src.txt"), "hello", "rw-rw-r--"); // public source
        ExtendedFileAttributes.setFileAttribute(src, PROP, "a node property");
        Path dest = Files.createDirectory(dir.resolve("dest"));

        nodeUtil.copy(toURI(src), toURI(dest), caller, "copy.txt");

        Path copy = dest.resolve("copy.txt");
        Assert.assertEquals("hello", read(copy));
        Assert.assertEquals("a node property", ExtendedFileAttributes.getFileAttribute(copy, PROP));
        // created like a new node in a container without inheritPermissions: private, put() defaults
        Assert.assertEquals(putPerms(dest, false), perms(copy));
        Assert.assertFalse(perms(copy).contains(PosixFilePermission.OTHERS_READ));
        Assert.assertEquals(caller.getUidNumber(), Files.getAttribute(copy, "unix:uid"));
        Assert.assertEquals(caller.defaultGroup, Files.getAttribute(copy, "unix:gid"));
        // source untouched
        Assert.assertEquals("hello", read(src));
        Assert.assertEquals(PosixFilePermissions.fromString("rw-rw-r--"), perms(src));

        // null destName keeps the source name
        nodeUtil.copy(toURI(src), toURI(dest), caller, null);
        Assert.assertEquals("hello", read(dest.resolve("src.txt")));
    }

    @Test
    public void testCopyContainerNode() throws Exception {
        // src/a.txt, src/sub/b.txt, src/sub/rel -> ../a.txt, src/abs -> <absolute path of a.txt>
        Path dir = testDir("testCopyContainerNode");
        Path src = Files.createDirectory(dir.resolve("src"));
        Path a = writeFile(src.resolve("a.txt"), "aaa", "rw-rw----");
        Path sub = Files.createDirectory(src.resolve("sub"));
        writeFile(sub.resolve("b.txt"), "bbb", "rw-rw----");
        ExtendedFileAttributes.setFileAttribute(sub, PROP, "container property");
        Files.createSymbolicLink(sub.resolve("rel"), Paths.get("../a.txt"));
        Files.createSymbolicLink(src.resolve("abs"), a);
        // the copy goes one level deeper than the source, so a relative link copied as-is would break
        Path dest = Files.createDirectories(dir.resolve("dest/level2"));

        nodeUtil.copy(toURI(src), toURI(dest), caller, null);

        Path copy = dest.resolve("src");
        Assert.assertEquals("aaa", read(copy.resolve("a.txt")));
        Assert.assertEquals("bbb", read(copy.resolve("sub/b.txt")));
        Assert.assertEquals("container property", ExtendedFileAttributes.getFileAttribute(copy.resolve("sub"), PROP));
        Assert.assertEquals(putPerms(dest, true), perms(copy));
        Assert.assertEquals(putPerms(dest, true), perms(copy.resolve("sub")));

        // links are copied as links, never followed
        Path relCopy = copy.resolve("sub/rel");
        Assert.assertTrue(Files.isSymbolicLink(relCopy));
        Assert.assertTrue(Files.isSymbolicLink(copy.resolve("abs")));
        // ...and still point at the same node as the source links (VOSpace LinkNode semantics)
        Path relTarget = Files.readSymbolicLink(relCopy);
        Assert.assertFalse("re-anchored link stays relative", relTarget.isAbsolute());
        Assert.assertEquals(a, relCopy.getParent().resolve(relTarget).normalize());
        Assert.assertEquals(a, Files.readSymbolicLink(copy.resolve("abs")));

        // source tree untouched
        Assert.assertEquals(Paths.get("../a.txt"), Files.readSymbolicLink(sub.resolve("rel")));
        Assert.assertEquals("bbb", read(sub.resolve("b.txt")));
    }

    @Test
    public void testCopyInheritsPermissions() throws Exception {
        Path dir = testDir("testCopyInheritsPermissions");
        Path src = Files.createDirectory(dir.resolve("src"));
        writeFile(src.resolve("f.txt"), "fff", "rw-rw----");
        Files.createDirectory(src.resolve("sub"));

        // public destination container with inheritPermissions (default ACL), set the way put() does
        Path dest = Files.createDirectory(dir.resolve("dest"));
        final Set<Integer> ro = new TreeSet<>(Collections.singletonList(RO_GID));
        final Set<Integer> rw = new TreeSet<>(Collections.singletonList(RW_GID));
        AclCommandExecutor destACL = new AclCommandExecutor(dest, true);
        destACL.setACL(true, ro, rw);
        destACL.setACL(true, ro, rw, true);

        nodeUtil.copy(toURI(src), toURI(dest), caller, null);

        // every copied node has the groups and public flag of the destination, and every copied
        // container inherits inheritPermissions, i.e. has the same default ACL as the destination
        // (compared with the destination itself rather than with ro/rw: AclCommandExecutor also
        // reports the owning group entry of a default ACL)
        Assert.assertTrue(destACL.getReadOnlyACL(true).contains(RO_GID));
        Assert.assertTrue(destACL.getReadWriteACL(true).contains(RW_GID));
        Path copy = dest.resolve("src");
        for (Path p : Arrays.asList(copy, copy.resolve("f.txt"), copy.resolve("sub"))) {
            boolean isDir = Files.isDirectory(p);
            AclCommandExecutor acl = new AclCommandExecutor(p, isDir);
            Assert.assertEquals("ro " + p, ro, acl.getReadOnlyACL());
            Assert.assertEquals("rw " + p, rw, acl.getReadWriteACL());
            Assert.assertTrue("public " + p, perms(p).contains(PosixFilePermission.OTHERS_READ));
            if (isDir) {
                Assert.assertEquals("default ro " + p, destACL.getReadOnlyACL(true), acl.getReadOnlyACL(true));
                Assert.assertEquals("default rw " + p, destACL.getReadWriteACL(true), acl.getReadWriteACL(true));
            }
        }
    }

    @Test
    public void testCopyRollback() throws Exception {
        // a FIFO cannot be a node: the copy must fail and leave nothing behind
        Path dir = testDir("testCopyRollback");
        Path src = Files.createDirectory(dir.resolve("src"));
        writeFile(src.resolve("f1.txt"), "111", "rw-rw----");
        Path sub = Files.createDirectory(src.resolve("sub"));
        writeFile(sub.resolve("f2.txt"), "222", "rw-rw----");
        Process mkfifo = new ProcessBuilder("mkfifo", sub.resolve("fifo").toString()).start();
        Assert.assertEquals("mkfifo", 0, mkfifo.waitFor());
        Path dest = Files.createDirectory(dir.resolve("dest"));

        try {
            nodeUtil.copy(toURI(src), toURI(dest), caller, null);
            Assert.fail("expected IOException");
        } catch (IOException expected) {
            log.info("caught expected: " + expected);
            Assert.assertTrue(expected.getMessage(), expected.getMessage().contains("unsupported file type"));
        }
        Assert.assertFalse("partial copy removed", Files.exists(dest.resolve("src"), LinkOption.NOFOLLOW_LINKS));
        Assert.assertEquals("source untouched", "222", read(sub.resolve("f2.txt")));
    }

    @Test
    public void testCopyDestinationExists() throws Exception {
        Path dir = testDir("testCopyDestinationExists");
        Path src = writeFile(dir.resolve("src.txt"), "new", "rw-rw----");
        Path dest = Files.createDirectory(dir.resolve("dest"));
        Path existing = writeFile(dest.resolve("src.txt"), "existing", "rw-rw----");

        try {
            nodeUtil.copy(toURI(src), toURI(dest), caller, null);
            Assert.fail("expected FileAlreadyExistsException");
        } catch (FileAlreadyExistsException expected) {
            log.debug("caught expected: " + expected);
        }
        // the rollback must never remove something the copy did not create
        Assert.assertEquals("existing", read(existing));
    }

    @Test
    public void testMove() throws Exception {
        // same file system: rename
        Path dir = testDir("testMove");
        Path src = writeFile(dir.resolve("src.txt"), "move me", "rw-rw----");
        Path dest = Files.createDirectory(dir.resolve("dest"));

        nodeUtil.move(toURI(src), toURI(dest), caller, "moved.txt");

        Assert.assertFalse(Files.exists(src));
        Assert.assertEquals("move me", read(dest.resolve("moved.txt")));
    }

    @Test
    public void testMoveByCopy() throws Exception {
        // the move fallback (rename fails with EXDEV across file systems / quota realms) must be lossless
        Path dir = testDir("testMoveByCopy");
        Path src = Files.createDirectory(dir.resolve("src"));
        Path f = writeFile(src.resolve("f.txt"), "fff", "rw-rw-r--");
        ExtendedFileAttributes.setFileAttribute(f, PROP, "file property");
        final Set<Integer> ro = new TreeSet<>(Collections.singletonList(RO_GID));
        final Set<Integer> rw = new TreeSet<>(Collections.singletonList(RW_GID));
        new AclCommandExecutor(f, false).setACL(true, ro, rw);
        Path sub = Files.createDirectory(src.resolve("sub"));
        AclCommandExecutor subACL = new AclCommandExecutor(sub, true);
        subACL.setACL(false, ro, Collections.emptySet());
        subACL.setACL(false, ro, Collections.emptySet(), true);
        Files.createSymbolicLink(sub.resolve("rel"), Paths.get("../f.txt"));
        final FileTime old = FileTime.fromMillis(1000000000000L);
        Files.setLastModifiedTime(f, old);
        Files.setLastModifiedTime(sub, old);
        final Set<PosixFilePermission> fperms = perms(f);
        final Set<PosixFilePermission> subPerms = perms(sub);

        Path dest = Files.createDirectory(dir.resolve("dest")).resolve("src");
        nodeUtil.moveByCopy(src, dest);

        Assert.assertFalse("source removed", Files.exists(src, LinkOption.NOFOLLOW_LINKS));
        Path f2 = dest.resolve("f.txt");
        Path sub2 = dest.resolve("sub");
        Assert.assertEquals("fff", read(f2));
        Assert.assertEquals("file property", ExtendedFileAttributes.getFileAttribute(f2, PROP));
        Assert.assertEquals(fperms, perms(f2));
        Assert.assertEquals(old, Files.getLastModifiedTime(f2));
        Assert.assertEquals(ro, new AclCommandExecutor(f2, false).getReadOnlyACL());
        Assert.assertEquals(rw, new AclCommandExecutor(f2, false).getReadWriteACL());
        Assert.assertEquals(subPerms, perms(sub2));
        Assert.assertEquals(old, Files.getLastModifiedTime(sub2));
        Assert.assertEquals(ro, new AclCommandExecutor(sub2, true).getReadOnlyACL(true));
        // link target string kept as is, like rename(2)
        Assert.assertEquals(Paths.get("../f.txt"), Files.readSymbolicLink(sub2.resolve("rel")));
    }

    @Test
    public void testMoveByCopyFailureKeepsSource() throws Exception {
        Path dir = testDir("testMoveByCopyFailureKeepsSource");
        Path src = Files.createDirectory(dir.resolve("src"));
        writeFile(src.resolve("f.txt"), "fff", "rw-rw----");
        Process mkfifo = new ProcessBuilder("mkfifo", src.resolve("fifo").toString()).start();
        Assert.assertEquals("mkfifo", 0, mkfifo.waitFor());
        Path dest = Files.createDirectory(dir.resolve("dest")).resolve("src");

        try {
            nodeUtil.moveByCopy(src, dest);
            Assert.fail("expected IOException");
        } catch (IOException expected) {
            log.debug("caught expected: " + expected);
        }
        Assert.assertFalse("partial copy removed", Files.exists(dest, LinkOption.NOFOLLOW_LINKS));
        Assert.assertEquals("source intact", "fff", read(src.resolve("f.txt")));
    }

    @Test
    public void testIsQuotaExceeded() {
        Assert.assertTrue(NodeUtil.isQuotaExceeded(new FileSystemException("/a", null, "Disk quota exceeded")));
        Assert.assertTrue(NodeUtil.isQuotaExceeded(new FileSystemException("/a", null, "No space left on device")));
        Assert.assertTrue(NodeUtil.isQuotaExceeded(new IOException("wrapper", new IOException("Disk quota exceeded"))));
        Assert.assertFalse(NodeUtil.isQuotaExceeded(new FileSystemException("/a", null, "Permission denied")));
        Assert.assertFalse(NodeUtil.isQuotaExceeded(new IOException((String) null)));
        Assert.assertFalse(NodeUtil.isQuotaExceeded(null));
    }
}
