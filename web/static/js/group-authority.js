export const APPV26_GROUP_AUTHORITY_OPTIONS = [
    {
        key: 'read',
        name: 'Read',
        desc: 'Members can read one another’s owned domains. Each owner still has full control of its own domains.',
    },
    {
        key: 'read_write',
        name: 'Read + write',
        desc: 'Members can read and add memories across the group, but cannot modify or deprecate one another’s records.',
    },
    {
        key: 'read_write_modify',
        name: 'Read + write + modify',
        desc: 'Members can read, add, modify, challenge, deprecate, and reinstate across the group.',
    },
];
