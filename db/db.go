package db

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"sync"

	"github.com/antonybholmes/go-seqs"
	"github.com/antonybholmes/go-sys"
	"github.com/antonybholmes/go-sys/db"
	"github.com/antonybholmes/go-users"
	"github.com/antonybholmes/go-web/auth/sqlite"
	webquery "github.com/antonybholmes/go-web/query"
)

type (
	SeqDB struct {
		db  *sql.DB
		url string
	}
)

const (
	DatasetsSql = `SELECT DISTINCT
		d.public_id,
		g.name AS genome,
		a.name AS assembly,
		ins.name AS institution,
		d.name
		FROM datasets d
		JOIN institutions ins ON d.institution_id = ins.id
		JOIN assemblies a ON d.assembly_id = a.id
		JOIN genomes g ON a.genome_id = g.id
		JOIN dataset_permissions dp ON d.id = dp.dataset_id
		JOIN permissions p ON dp.permission_id = p.id
		WHERE 
			<<PERMISSIONS>>
			AND LOWER(a.name) = :assembly
		ORDER BY
			g.name, 
			a.name,
			ins.name,
			d.name`

	// TechnologyDatasetsSql = `SELECT DISTINCT
	// 	d.public_id,
	// 	a.name as assembly,
	// 	t.name as technology,
	// 	d.name
	// 	FROM datasets d
	// 	JOIN assemblies a ON d.assembly_id = a.id
	// 	JOIN technologies t ON d.technology_id = t.id
	// 	JOIN dataset_permissions dp ON d.id = dp.dataset_id
	// 	JOIN permissions p ON dp.permission_id = p.id
	// 	WHERE
	// 		<<PERMISSIONS>>
	// 		AND t.name = :technology
	// 		AND LOWER(a.name) = :assembly
	// 	ORDER BY
	// 		a.name,
	// 		d.name`

	//const TRACK_SQL = `SELECT name, reads FROM track`

	CanViewSampleSql = `SELECT DISTINCT
		s.public_id
		FROM samples s
		JOIN datasets d ON s.dataset_id = d.id
		JOIN dataset_permissions dp ON d.id = dp.dataset_id
		JOIN permissions p ON dp.permission_id = p.id
		WHERE
			<<PERMISSIONS>>
			AND s.public_id = :id`

	SelectSampleSql = `SELECT DISTINCT
		s.public_id,
		g.name AS genome,
		a.name AS assembly,
		t.name AS technology,
		ins.name AS institution,
		d.name AS dataset_name,
		s.name AS sample_name,
		st.name AS sample_type, 
		s.reads,
		s.url,
		s.public_url, 
		json(s.tags) AS tags
		FROM samples s
		JOIN datasets d ON s.dataset_id = d.id
		JOIN institutions ins ON d.institution_id = ins.id
		JOIN assemblies a ON d.assembly_id = a.id
		JOIN genomes g ON a.genome_id = g.id
		JOIN technologies t ON s.technology_id = t.id
		JOIN sample_types st ON s.type_id = st.id`

	DatasetSamplesSql = SelectSampleSql +
		` WHERE d.public_id = :id
		ORDER BY s.name`

	SampleFromIdSql = SelectSampleSql +
		` WHERE s.public_id = :id`

	BaseSearchSamplesSql = SelectSampleSql +
		` JOIN dataset_permissions dp ON d.id = dp.dataset_id
		JOIN permissions p ON dp.permission_id = p.id
		WHERE 
			<<PERMISSIONS>>
			AND LOWER(a.name) = :assembly`

	AllSamplesSql = BaseSearchSamplesSql +
		` ORDER BY 
			t.name,
			ins.name,
			d.name, 
			s.name`

	SearchSamplesSql = BaseSearchSamplesSql +
		` AND (
			s.public_id = :id 
			OR d.public_id = :id 
			OR LOWER(t.name) = :id 
			OR d.name LIKE :q 
			OR s.name LIKE :q)
		ORDER BY 
			t.name,
			ins.name,
			d.name, 
			s.name`
)

var (
	instance *SeqDB
	once     sync.Once
)

func Init(path string) *SeqDB {
	once.Do(func() {
		instance = NewSeqDB(path)
	})

	return instance
}

func NewSeqDB(dbpath string) *SeqDB {
	db := sys.Must(sql.Open(db.Sqlite3DB, dbpath+db.SqliteDSN))

	// folder of db
	path := filepath.Dir(dbpath)

	//x := sys.Must(db.Prepare(ALL_TRACKS_SQL))

	return &SeqDB{url: path, db: db}
}

func CanViewSample(sampleId string,
	user *users.User) error {
	isAdmin := users.UserIsAdmin(user.AccessControl)
	permissions := users.UserPermissions(user.AccessControl)

	namedArgs := []any{sql.Named("id", sampleId)}

	query, err := sqlite.MakePermissionsSql(CanViewSampleSql, permissions, isAdmin, &namedArgs)
	if err != nil {
		return err
	}

	var id string
	err = instance.db.QueryRow(query, namedArgs...).Scan(&id)

	// no rows means no permission
	if err != nil {
		return err
	}

	// sanity
	if id != sampleId {
		return fmt.Errorf("permission denied to view sample %s", sampleId)
	}

	return nil
}

// func (sdb *SeqDB) Platforms(assembly string, isAdmin bool, permissions []string) ([]*Platform, error) {
// 	namedArgs := []any{sql.Named("assembly", web.FormatParam(assembly))}

// 	query := sqlite.MakePermissionsSql(TechnologiesSql, isAdmin, permissions, &namedArgs)

// 	rows, err := sdb.db.Query(query, namedArgs...)

// 	if err != nil {
// 		return nil, err //fmt.Errorf("there was an error with the database query")
// 	}

// 	defer rows.Close()

// 	ret := make([]*Platform, 0, 10)

// 	for rows.Next() {
// 		var platform Platform

// 		err := rows.Scan(&platform.Genome,
// 			&platform.Assembly,
// 			&platform.Platform)

// 		if err != nil {
// 			return nil, err //fmt.Errorf("there was an error with the database records")
// 		}

// 		ret = append(ret, &platform)
// 	}

// 	return ret, nil
// }

func Datasets(assembly string, isAdmin bool, permissions []string) ([]*seqs.Dataset, error) {
	assembly, err := webquery.ValidateLowerCaseValue(assembly)
	if err != nil {
		return nil, err
	}

	namedArgs := []any{sql.Named("assembly", assembly)}

	query, err := sqlite.MakePermissionsSql(DatasetsSql, permissions, isAdmin, &namedArgs)
	if err != nil {
		return nil, err
	}

	// execute query

	rows, err := instance.db.Query(query, namedArgs...)

	if err != nil {
		return nil, err //fmt.Errorf("there was an error with the database query")
	}

	defer rows.Close()

	ret := make([]*seqs.Dataset, 0, 10)

	for rows.Next() {
		var dataset seqs.Dataset

		err := rows.Scan(&dataset.Id,
			&dataset.Assembly,
			&dataset.Platform,
			&dataset.Institution,
			&dataset.Name)

		if err != nil {
			return nil, err //fmt.Errorf("there was an error with the database records")
		}

		ret = append(ret, &dataset)
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	return ret, nil
}

// func (sdb *SeqDB) PlatformDatasets(platform string, assembly string, isAdmin bool, permissions []string) ([]*Dataset, error) {
// 	// build sql.Named args

// 	namedArgs := []any{sql.Named("assembly", web.FormatParam(assembly)),
// 		sql.Named("platform", platform)}

// 	query := sqlite.MakePermissionsSql(TechnologyDatasetsSql, isAdmin, permissions, &namedArgs)

// 	// execute query

// 	rows, err := sdb.db.Query(query, namedArgs...)

// 	if err != nil {
// 		return nil, err //fmt.Errorf("there was an error with the database query")
// 	}

// 	defer rows.Close()

// 	ret := make([]*Dataset, 0, 10)

// 	for rows.Next() {
// 		var dataset Dataset

// 		err := rows.Scan(&dataset.Id,
// 			&dataset.Genome,
// 			&dataset.Assembly,
// 			&dataset.Platform,
// 			&dataset.Name)

// 		if err != nil {
// 			return nil, err //fmt.Errorf("there was an error with the database records")
// 		}

// 		ret = append(ret, &dataset)
// 	}

// 	return ret, nil
// }

func Samples(datasetId string) ([]*seqs.Sample, error) {
	rows, err := instance.db.Query(DatasetSamplesSql, sql.Named("id", datasetId))

	if err != nil {
		return nil, err //fmt.Errorf("there was an error with the database query")
	}

	defer rows.Close()

	ret := make([]*seqs.Sample, 0, 10)

	for rows.Next() {
		sample, err := seqs.RowsToSample(rows)

		if err != nil {
			return nil, err //fmt.Errorf("there was an error with the database records")
		}

		ret = append(ret, sample)
	}

	return ret, nil
}

func Search(query string,
	assembly string,
	user *users.User) ([]*seqs.Sample, error) {
	isAdmin := users.UserIsAdmin(user.AccessControl)
	permissions := users.UserPermissions(user.AccessControl)

	var rows *sql.Rows
	var err error

	assembly, err = webquery.ValidateValue(assembly)
	if err != nil {
		return nil, err
	}

	if query != "" {
		query = strings.TrimSpace(query)

		namedArgs := []any{sql.Named("assembly", assembly),
			sql.Named("id", query),
			sql.Named("q", fmt.Sprintf("%%%s%%", query)),
		}

		query, err := sqlite.MakePermissionsSql(SearchSamplesSql, permissions, isAdmin, &namedArgs)
		if err != nil {
			return nil, err
		}

		// if platform != "" {
		// 	// platform specific search
		// 	rows, err = sdb.db.Query(SearchPlatformSamplesSql,
		// 		sql.Named("assembly", assembly),
		// 		sql.Named("platform", platform),
		// 		sql.Named("id", query),
		// 		sql.Named("q", fmt.Sprintf("%%%s%%", query)))

		// } else {
		//search all platforms within assembly
		rows, err = instance.db.Query(query, namedArgs...)
		//}
	} else {
		namedArgs := []any{sql.Named("assembly", assembly)}

		query, err := sqlite.MakePermissionsSql(AllSamplesSql, permissions, isAdmin, &namedArgs)
		if err != nil {
			return nil, err
		}

		rows, err = instance.db.Query(query, namedArgs...)
	}

	defer rows.Close()

	ret := make([]*seqs.Sample, 0, 10)

	for rows.Next() {
		sample, err := seqs.RowsToSample(rows)

		if err != nil {
			return nil, err //fmt.Errorf("there was an error with the database records")
		}

		// if dataset == nil || dataset.Id != datasetId {
		// 	dataset = &Dataset{
		// 		Id:       datasetId,
		// 		Genome:   genome,
		// 		Assembly: assembly,
		// 		Platform: platform,
		// 		Name:     name,
		// 		Samples:  make([]*Sample, 0, 10),
		// 	}

		// 	datasets = append(datasets, dataset)
		// }

		//sample.Tags = TagsToList(tags)

		//dataset.Samples = append(dataset.Samples, sample)
		ret = append(ret, sample)
	}

	return ret, nil
}

func ReaderFromId(sampleId string, binWidth int) (seqs.SeqReader, error) {

	//const FIND_TRACK_SQL = `SELECT platform, genome, name, reads, stat_mode, url FROM tracks WHERE seq.publicId = ?1`

	row := instance.db.QueryRow(SampleFromIdSql, sql.Named("id", sampleId))

	sample, err := seqs.RowToSample(row)

	if err != nil {
		return nil, err
	}

	//url := filepath.Join(sdb.url, sample.Url)

	//log.Debug().Msgf("creating reader for sample %s with url %s and type %s", sample.Id, sample.Type)

	switch sample.Type {
	case seqs.SampleTypeBigWig:
		return seqs.NewBigWigReader(sample, binWidth)
	default:
		return seqs.NewDBSeqReader(sample, filepath.Join(instance.url, sample.Url), binWidth)
	}

}
