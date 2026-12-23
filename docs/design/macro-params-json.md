# Macro params from json file

## Type of params

// plumber:context `"structure:domain.entity".Filter_Article`
// @blue.database.jet.entity_query_adapter table=Article
// plumber:depends_on `"structure:domain.entity".Filter_Article`
// plumber:scope "Adapter" type=`"structure:adapter.outbound.database.jet.pgsql.model".Article`

// plumber:context `"structure:adapter.outbound.database.jet.pgsql.model".Article`
//
// @blue.database.jet.schema table=Article
// plumber:scope "Domain" type=`"structure:domain.entity".Article`
//
// @blue.database.jet.model.converter revision=ArticleRevision
// @blue.database.jet.repository_versioned domain=Article table=Article revision=ArticleRevision

// plumber:context `"structure:adapter.outbound.database.jet.pgsql.model".ArticleVersioned`
// @blue.database.jet.schema_versioned



// @blue.database.jet.repository_versioned
// plumber:param "Table.Model"    type=`"structure:adapter.outbound.database.jet.pgsql.model".Article`
// plumber:param "Table.Revision" type=`"structure:adapter.outbound.database.jet.pgsql.model".ArticleVersioned`
// plumber:param "Entity.Model"   type=`"structure:domain.entity".Article`
// plumber:param "Entity.Filter"  type=`"structure:domain.entity".Filter_Article`
