package com.runledger.config;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;

/**
 * Dual-pool PostgreSQL configuration (ADR-0004 & ADR-0011):
 * <ul>
 *   <li>{@code dataSource} (primary): short ACID transactions for runs, steps, attempts,
 *       budget_accounts, ledger_entries, and tiny loop fingerprints.</li>
 *   <li>{@code captureDataSource} (isolated): best-effort encrypted BYTEA writes/reads for
 *       {@code step_responses} with tight connection/timeout bounds so TOAST I/O never stalls
 *       hot ledger locks.</li>
 * </ul>
 */
@Configuration
@EnableConfigurationProperties(RunLedgerProperties.class)
public class DataSourceConfig {

    @Bean(name = "dataSource")
    @Primary
    public HikariDataSource ledgerDataSource(
            @Value("${spring.datasource.url}") String url,
            @Value("${spring.datasource.username}") String username,
            @Value("${spring.datasource.password}") String password) {
        HikariConfig cfg = new HikariConfig();
        cfg.setPoolName("runledger-ledger");
        cfg.setJdbcUrl(url);
        cfg.setUsername(username);
        cfg.setPassword(password);
        cfg.setMaximumPoolSize(20);
        cfg.setMinimumIdle(2);
        cfg.setConnectionTimeout(3000);
        return new HikariDataSource(cfg);
    }

    @Bean(name = "captureDataSource")
    public HikariDataSource captureDataSource(
            @Value("${spring.datasource.url}") String url,
            @Value("${spring.datasource.username}") String username,
            @Value("${spring.datasource.password}") String password,
            RunLedgerProperties rlProps) {
        HikariConfig cfg = new HikariConfig();
        cfg.setPoolName("runledger-capture");
        cfg.setJdbcUrl(url);
        cfg.setUsername(username);
        cfg.setPassword(password);
        cfg.setMaximumPoolSize(rlProps.getPools().getCaptureMaxPoolSize());
        cfg.setMinimumIdle(1);
        cfg.setConnectionTimeout(rlProps.getPools().getCaptureConnectionTimeoutMs());
        return new HikariDataSource(cfg);
    }

    @Bean(name = "transactionManager")
    @Primary
    public PlatformTransactionManager ledgerTransactionManager(@Qualifier("dataSource") DataSource ledgerDs) {
        return new DataSourceTransactionManager(ledgerDs);
    }

    @Bean(name = "captureTransactionManager")
    public PlatformTransactionManager captureTransactionManager(@Qualifier("captureDataSource") DataSource captureDs) {
        return new DataSourceTransactionManager(captureDs);
    }

    @Bean(name = "jdbcClient")
    @Primary
    public JdbcClient ledgerJdbcClient(@Qualifier("dataSource") DataSource ledgerDs) {
        return JdbcClient.create(ledgerDs);
    }

    @Bean(name = "captureJdbcClient")
    public JdbcClient captureJdbcClient(@Qualifier("captureDataSource") DataSource captureDs) {
        return JdbcClient.create(captureDs);
    }

    @Bean(name = "ledgerTransactionTemplate")
    @Primary
    public TransactionTemplate ledgerTransactionTemplate(
            @Qualifier("transactionManager") PlatformTransactionManager txManager) {
        return new TransactionTemplate(txManager);
    }

    @Bean(name = "captureTransactionTemplate")
    public TransactionTemplate captureTransactionTemplate(
            @Qualifier("captureTransactionManager") PlatformTransactionManager txManager) {
        TransactionTemplate tt = new TransactionTemplate(txManager);
        tt.setTimeout(1);
        return tt;
    }
}
