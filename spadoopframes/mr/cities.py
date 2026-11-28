from mrjob.job import MRJob

class CityZipCount(MRJob):

    def mapper(self, _, line):
        # fields: city, state abbreviation, state, county, population, zip codes, id
        fields = line.rstrip('\n').split('\t')
        # skips the "Source:" line, the header line and any other malformed line
        if len(fields) != 7 or not fields[6].strip().isdigit():
            return
        zips = fields[5].strip()
        if zips == '':
            zip_count = 0
        else:
            zip_count = len(zips.split())
        yield zip_count, 1

    def combiner(self, key, values):
        # partial sums per mapper; same operation as the reducer, so it is safe
        yield key, sum(values)

    def reducer(self, key, values):
        yield key, sum(values)

if __name__ == '__main__':
    CityZipCount.run()
