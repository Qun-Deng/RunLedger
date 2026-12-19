package com.runledger.db;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class FlywaySchemaIntegrationTest {

    @Container
    static PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:16-alpine")
            .withDatabaseName("runledger")
            .withUsername("runledger")
            .withPassword("runledger");

    @DynamicPropertySource
    static void datasource(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
    }

    @SuppressWarnings("SpringJavaInjectionPointsAutowiringInspection")
    @Autowired
    JdbcClient jdbc;

    @Test
    void flywayAppliesM0SchemaAndStartsSpringContext() {
        List<String> tables = jdbc.sql("""
                        select table_name
                        from information_schema.tables
                        where table_schema = 'public' and table_name <> 'flyway_schema_history'
                        order by table_name
                        """)
                .query(String.class)
                .list();

        assertThat(tables).hasSize(17);
        assertThat(tables).contains(
                "budget_accounts", "runs", "steps", "attempts", "ledger_entries",
                "run_tool_fingerprints", "step_responses", "api_keys");

        Integer applied = jdbc.sql("select count(*) from flyway_schema_history where success")
                .query(Integer.class)
                .single();
        assertThat(applied).isEqualTo(4);

        Integer idleCol = jdbc.sql("""
                        select count(*) from information_schema.columns
                        where table_schema = 'public' and table_name = 'runs' and column_name = 'idle_ttl_seconds'
                        """)
                .query(Integer.class)
                .single();
        assertThat(idleCol).isEqualTo(1);
    }

    @Test
    void v2StepsCompletedConstraintTreatsRetryableFailedAsNonTerminal() {
        String definition = jdbc.sql("""
                        select pg_get_constraintdef(oid)
                        from pg_constraint
                        where conname = 'steps_state_completed_pair'
                        """)
                .query(String.class)
                .single();
        assertThat(definition).contains("in_progress").contains("retryable_failed");
    }

    @Test
    void m0TriggersArePresent() {
        List<String> triggers = jdbc.sql("""
                        select trigger_name
                        from information_schema.triggers
                        where trigger_schema = 'public'
                        order by trigger_name
                        """)
                .query(String.class)
                .list();

        assertThat(triggers).contains(
                "budget_accounts_guard_trg",
                "ledger_entries_append_only_trg",
                "price_books_immutable_trg");
    }
}
