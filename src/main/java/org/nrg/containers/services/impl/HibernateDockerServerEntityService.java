package org.nrg.containers.services.impl;

import org.nrg.containers.daos.DockerServerEntityRepository;
import org.nrg.containers.model.server.docker.DockerServerEntity;
import org.nrg.containers.services.DockerServerEntityService;
import org.nrg.framework.orm.hibernate.AbstractHibernateEntityService;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Date;

@Service
@Transactional
public class HibernateDockerServerEntityService
        extends AbstractHibernateEntityService<DockerServerEntity, DockerServerEntityRepository>
        implements DockerServerEntityService {
    @Override
    public DockerServerEntity getServer() {
        return getDao().getUniqueEnabledServer();
    }

    @Override
    public void updateLastEventCheckTime(final long serverId, final Date lastEventCheckTime) {
        getDao().updateLastEventCheckTime(serverId, lastEventCheckTime);
    }
}
