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
*  $Revision: 5 $
*
************************************************************************
 */

package org.opencadc.vospace.server.transfers;

import ca.nrc.cadc.uws.Job;
import ca.nrc.cadc.uws.server.JobUpdater;
import java.net.URI;
import java.net.URL;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.apache.log4j.Logger;
import org.opencadc.vospace.DataNode;
import org.opencadc.vospace.VOS;
import org.opencadc.vospace.VOSURI;
import org.opencadc.vospace.server.LocalServiceURI;
import org.opencadc.vospace.server.NodePersistence;
import org.opencadc.vospace.server.PathResolver;
import org.opencadc.vospace.transfer.Direction;
import org.opencadc.vospace.transfer.Transfer;

/**
 * pullToVoSpace: the service reads the data from a remote endpoint supplied by the
 * client and writes it into the target DataNode (VOSpace 2.1 section 6.4.2). The
 * target DataNode is created if it does not exist, as in pushToVoSpace.
 *
 * <p>See ThirdPartyTransferAction for the security model and the job result.
 *
 * @author pdowler
 */
public class PullToVOSpaceAction extends ThirdPartyTransferAction {
    private static final Logger log = Logger.getLogger(PullToVOSpaceAction.class);

    private static final Set<URI> REMOTE_PROTOCOLS = new HashSet<>(
            Arrays.asList(VOS.PROTOCOL_HTTPS_GET, VOS.PROTOCOL_HTTP_GET));

    public PullToVOSpaceAction(NodePersistence per, JobUpdater ju, Job job, Transfer transfer) {
        super(per, ju, job, transfer);
    }

    @Override
    protected Set<URI> getRemoteProtocols() {
        return REMOTE_PROTOCOLS;
    }

    @Override
    protected VOSURI doTransfer(VOSURI target, List<URL> remoteEndpoints) throws Exception {
        // remember if the node exists so a node created here can be removed if every attempt fails
        PathResolver pr = new PathResolver(nodePersistence, authorizer);
        PathResolver.ResolvedNode rn = pr.getTargetNode(target.getPath());
        final boolean created = (rn != null && rn.node == null);

        // same create-or-reuse rules and permission checks as pushToVoSpace
        DataNode dn = PushToVOSpaceNegotiation.ensureAndGetDataNode(target, nodePersistence, authorizer);
        LocalServiceURI loc = new LocalServiceURI(nodePersistence.getResourceID());
        VOSURI dataNode = loc.getURI(dn);
        try {
            // content length is not known until the remote GET: the files endpoint enforces the exact limit
            checkQuota(dn, null);

            URL put = getLocalEndpoint(dataNode, Direction.pushToVoSpace, VOS.PROTOCOL_HTTPS_PUT, VOS.PROTOCOL_HTTP_PUT);
            tryEach(remoteEndpoints, remote -> copyBytes(remote, policy, put, null));
            return dataNode;
        } catch (Exception ex) {
            if (created) {
                // do not leave an empty node behind for a pull that never wrote anything
                try {
                    nodePersistence.delete(dn);
                } catch (Exception cleanup) {
                    log.warn("failed to remove node created for failed pullToVoSpace: " + dataNode.getPath(), cleanup);
                }
            }
            throw ex;
        }
    }
}
