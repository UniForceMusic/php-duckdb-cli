<?php

namespace UniForceMusic\PHPDuckDBCLI\Integrations\Sentience;

use Closure;
use Sentience\Database\DriverInterface;
use Sentience\Database\Schemas\PgSQLSchema;
use Sentience\Database\Schemas\SchemaInterface;
use Sentience\Database\Sockets\SocketAbstract;

class DuckDBDriver implements DriverInterface
{
    public function driver(): string
    {
        return 'duckdb';
    }

    public function adapter(
        string $name,
        ?SocketAbstract $socket,
        array $queries,
        array $options,
        ?Closure $debug,
        bool $usePDOAdapter = false
    ): DuckDBAdapter {
        return new DuckDBAdapter(
            $name,
            $socket,
            $queries,
            $options,
            $debug
        );
    }

    public function dialect(int|string $version, array $options = []): DuckDBDialect
    {
        return new DuckDBDialect($this, $version, $options);
    }

    public function schema(): SchemaInterface
    {
        return new PgSQLSchema();
    }
}
