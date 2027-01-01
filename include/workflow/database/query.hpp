#pragma once

#include <pqxx/pqxx>

namespace workflow::database {

template <typename Tx>
pqxx::result exec_query(Tx& tx, pqxx::zview sql, const pqxx::params& params) {
    if constexpr (requires { tx.exec(sql, params); }) {
        return tx.exec(sql, params);
    } else {
        return tx.exec_params(sql, params);
    }
}

}
