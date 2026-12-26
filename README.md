# senmlCat
Tool to convert SenML between formats and act as gateway server to other services

# usage

Use `-if` and `-of` to select the input and output formats. Both accept
`json` (default), `jsonl`, `xml`, `cbor`, and `mpack`. Output also accepts
`csv` and `linp`. With either option, senmlCat reads standard input when
no file is given and prints the result unless you set `-print=false` or
use `-post`. The older format switches still work.

## convert JSON SenML to XML

```sh
printf '%s' '[{"n":"temperature","v":21}]' | senmlCat -if json -of xml > file.xml
```

## convert XML SenML to CBOR

```sh
senmlCat -if xml -of cbor file.xml > file.cbor
```

## convert to Excel spreadsheet CSV file

```sh
senmlCat -if xml -resolve -of csv file.xml > foo.csv
```

Note that this moves times to excel times that are days since 1900

## listen for posts of SenML in JSON and send to influxdb

This listens on port 880 then writes to an influx instance at localhost where to
the database called "junk"

The -expand is needed to expand base values into each line of the Line Protocol

senmlCat -ijsons -http 8880 -expand -linp -print -post http://localhost:8086/write?db=junk

## Docker

