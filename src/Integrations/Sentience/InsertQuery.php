<?php

namespace UniForceMusic\PHPDuckDBCLI\Integrations\Sentience;

use Sentience\Database\Queries\Objects\QueryWithParams;
use Sentience\Database\Queries\Objects\Statement;

/**
 * @property DuckDBDatabase $database
 * @property DuckDBDialect $dialect
 */
class InsertQuery extends \Sentience\Database\Queries\InsertQuery
{
    public function toStatement(): Statement
    {
        if ($this->lastInsertId && (is_null($this->returning) || count($this->returning) > 0)) {
            $this->returning[] = $this->lastInsertId;
        }

        return parent::toStatement();
    }
}
