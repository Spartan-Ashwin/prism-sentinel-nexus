package com.nexus.prism.search.repository;

import com.nexus.prism.search.document.EventDocument;
import org.springframework.data.elasticsearch.repository.ElasticsearchRepository;
import org.springframework.stereotype.Repository;

import java.util.UUID;

@Repository
public interface EventSearchRepository extends ElasticsearchRepository<EventDocument, UUID> {
}