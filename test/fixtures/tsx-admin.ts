import { Admin } from '../../dist/index.js'

const admin = new Admin({
  clientId: 'tsx-test',
  bootstrapBrokers: [`127.0.0.1:${process.argv[2]}`],
  retries: 0
})

try {
  console.log(JSON.stringify(await admin.listTopics()))
} finally {
  await admin.close()
}
