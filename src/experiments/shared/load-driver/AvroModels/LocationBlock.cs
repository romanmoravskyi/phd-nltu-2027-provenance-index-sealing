// ------------------------------------------------------------------------------
// Hand-written to match the job's Avro schema exactly: there is no Avro code generation step in this .NET
// project (AvroSerializer<T>/AvroDeserializer<T> in PhD.Flink.Test.Common.Serialization use Avro.Reflect
// and drive off _SCHEMA, not a generated specific writer). Structured like the avrogen output in
// src/tests/PhD.Flink.Test.Common/org/romanmoravskyi/phd/avro/input/SensorReadingRawData.cs
// (private backing fields + public properties + ISpecificRecord.Get/Put) for consistency.
//
// Field order and the embedded schema JSON are load-bearing: Avro.Reflect's ReflectWriter/ReflectReader
// walk _SCHEMA.Fields to serialize and deserialize, so they must stay identical to the Java job's
// LocationBlock reader schema (src/jobs/episode-seal-job/src/main/avro/SensorMetadata.avsc). This nested
// record has no explicit "namespace" in the schema on purpose: per the Avro specification it inherits the
// enclosing SensorMetadata record's namespace
// (org.romanmoravskyi.phd.usecases.storageprovenance.model), like the Java side.
//
// LocationBlock is the shared subgraph that dedup targets: every sensor belonging to one location must
// produce a byte-identical LocationBlock (see StorageScenario.cs), so all field values here are pure
// functions of locationIndex/regionIndex, never of the owning sensor.
// ------------------------------------------------------------------------------
namespace org.romanmoravskyi.phd.avro.metadata
{
    using global::Avro;
    using global::Avro.Specific;

    public partial class LocationBlock : global::Avro.Specific.ISpecificRecord
    {
        public static global::Avro.Schema _SCHEMA = global::Avro.Schema.Parse("""
            {"type":"record","name":"LocationBlock","namespace":"org.romanmoravskyi.phd.usecases.storageprovenance.model","fields":[{"name":"locationId","type":"string"},{"name":"locationName","type":"string"},{"name":"region","type":"string"},{"name":"facilityType","type":"string"},{"name":"geohash","type":"string"}]}
            """);

        private string _locationId = string.Empty;
        private string _locationName = string.Empty;
        private string _region = string.Empty;
        private string _facilityType = string.Empty;
        private string _geohash = string.Empty;

        public virtual global::Avro.Schema Schema
        {
            get
            {
                return LocationBlock._SCHEMA;
            }
        }

        public string locationId
        {
            get
            {
                return this._locationId;
            }
            set
            {
                this._locationId = value;
            }
        }

        public string locationName
        {
            get
            {
                return this._locationName;
            }
            set
            {
                this._locationName = value;
            }
        }

        public string region
        {
            get
            {
                return this._region;
            }
            set
            {
                this._region = value;
            }
        }

        public string facilityType
        {
            get
            {
                return this._facilityType;
            }
            set
            {
                this._facilityType = value;
            }
        }

        public string geohash
        {
            get
            {
                return this._geohash;
            }
            set
            {
                this._geohash = value;
            }
        }

        public virtual object Get(int fieldPos)
        {
            switch (fieldPos)
            {
            case 0: return this.locationId;
            case 1: return this.locationName;
            case 2: return this.region;
            case 3: return this.facilityType;
            case 4: return this.geohash;
            default: throw new global::Avro.AvroRuntimeException("Bad index " + fieldPos + " in Get()");
            };
        }

        public virtual void Put(int fieldPos, object fieldValue)
        {
            switch (fieldPos)
            {
            case 0: this.locationId = (System.String)fieldValue; break;
            case 1: this.locationName = (System.String)fieldValue; break;
            case 2: this.region = (System.String)fieldValue; break;
            case 3: this.facilityType = (System.String)fieldValue; break;
            case 4: this.geohash = (System.String)fieldValue; break;
            default: throw new global::Avro.AvroRuntimeException("Bad index " + fieldPos + " in Put()");
            };
        }
    }
}
