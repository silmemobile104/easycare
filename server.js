const dns = require('dns');
dns.setServers(['8.8.8.8', '1.1.1.1']);
require('dotenv').config();
const express = require('express');
const mongoose = require('mongoose');
const cors = require('cors');
const path = require('path');
const fs = require('fs');
const multer = require('multer');
const http = require('http');
const { Server } = require('socket.io');
const ExcelJS = require('exceljs');
const { sendLineMessage, notifyWarrantyPending, setLineNotificationsEnabled, getLineNotificationsEnabled } = require('./send_line_message');

const app = express();
const PORT = process.env.PORT || 3005;

let io;

// Middleware
app.use(cors());
app.use(express.json());
app.use(express.static(path.join(__dirname)));

// Cloudinary Config
const cloudinary = require('cloudinary').v2;
const { CloudinaryStorage } = require('multer-storage-cloudinary');

cloudinary.config({
    cloud_name: process.env.CLOUDINARY_CLOUD_NAME,
    api_key: process.env.CLOUDINARY_API_KEY,
    api_secret: process.env.CLOUDINARY_API_SECRET
});

const storage = new CloudinaryStorage({
    cloudinary: cloudinary,
    params: {
        folder: 'easycare/claim', // Folder name in Cloudinary
        allowed_formats: ['jpg', 'png', 'jpeg'],
        // transformation: [{ width: 500, height: 500, crop: 'limit' }] // Optional: Resize
    },
});

const claimUpload = multer({ storage: storage });

const genericStorage = new CloudinaryStorage({
    cloudinary: cloudinary,
    params: {
        folder: 'easycare/finance',
        allowed_formats: ['jpg', 'png', 'jpeg', 'pdf']
    },
});

const genericUpload = multer({ storage: genericStorage });

const depositStorage = new CloudinaryStorage({
    cloudinary: cloudinary,
    params: {
        folder: 'easycare/deposit',
        allowed_formats: ['jpg', 'png', 'jpeg']
    },
});

const depositUpload = multer({ storage: depositStorage });

const manualExpenseStorage = new CloudinaryStorage({
    cloudinary: cloudinary,
    params: {
        folder: 'easycare/manual-expenses',
        allowed_formats: ['jpg', 'png', 'jpeg', 'pdf']
    },
});

const manualExpenseUpload = multer({ storage: manualExpenseStorage });

const memberStorage = new CloudinaryStorage({
    cloudinary: cloudinary,
    params: {
        folder: 'easycare/members',
        allowed_formats: ['jpg', 'png', 'jpeg']
    },
});

const memberUpload = multer({ storage: memberStorage });

const phoneDetailsStorage = new CloudinaryStorage({
    cloudinary: cloudinary,
    params: {
        folder: 'easycare/phonedetails',
        allowed_formats: ['jpg', 'png', 'jpeg']
    },
});

const phoneDetailsUpload = multer({ storage: phoneDetailsStorage });

async function expireOverdueInstallments() {
    const now = new Date();
    const overdueCutoff = new Date(Date.now() - (5 * 24 * 60 * 60 * 1000));
    await Warranty.updateMany(
        {
            'payment.method': 'Installment',
            'payment.schedule': {
                $elemMatch: {
                    status: 'Pending',
                    dueDate: { $lt: overdueCutoff }
                }
            },
            'warrantyDates.end': { $gte: now }
        },
        { $set: { 'warrantyDates.end': new Date(now.getTime() - 1000) } }
    );
}

async function getMemberBlacklistReasonsByMemberId(memberId) {
    const cutoff = new Date(Date.now() - (5 * 24 * 60 * 60 * 1000));
    const warranties = await Warranty.find({
        memberId: String(memberId),
        'payment.method': 'Installment',
        'payment.schedule': {
            $elemMatch: {
                status: 'Pending',
                dueDate: { $lt: cutoff }
            }
        }
    })
        .select({ memberId: 1, policyNumber: 1, payment: 1 })
        .lean();

    const reasons = [];
    for (const w of warranties) {
        const schedule = (w && w.payment && Array.isArray(w.payment.schedule)) ? w.payment.schedule : [];
        for (const s of schedule) {
            const due = s && s.dueDate ? new Date(s.dueDate) : null;
            if (!due) continue;
            if (s.status === 'Pending' && due < cutoff) {
                const daysOverdue = Math.floor((Date.now() - due.getTime()) / 86400000);
                reasons.push({
                    type: 'installment_overdue',
                    policyNumber: w.policyNumber || '-',
                    installmentNo: s.installmentNo,
                    dueDate: s.dueDate,
                    daysOverdue
                });
            }
        }
    }

    return reasons;
}

// MongoDB Connection
mongoose.connect(process.env.MONGO_URI, {
    tlsAllowInvalidCertificates: true
})
    .then(() => {
        console.log('Connected to MongoDB Atlas (Cloudinary Enabled)');
        // Drop unique index on memberId if it exists (to allow multi-package per member)
        mongoose.connection.collection('warranties').dropIndex('memberId_1').catch(err => {
            // Ignore error if index doesn't exist
            if (err.code !== 27) console.log('MemberId index already cleaned or not found');
        });
    })
    .catch(err => console.error('MongoDB connection error:', err));

// Mongoose Schema
const WarrantySchema = new mongoose.Schema({
    policyNumber: { type: String, unique: true, index: true },
    memberId: { type: String, index: true },
    shopName: String,
    protectionType: String,
    staffName: String,
    devicePrice: Number,
    installmentsPaid: { type: Number, default: 1 },
    usedCoverage: { type: Number, default: 0 },
    customer: {
        firstName: String,
        lastName: String,
        phone: String,
        dob: Date,
        age: Number,
        address: String
    },
    device: {
        type: { type: String }, // 'type' is a reserved keyword in some contexts, but works in nested objects
        model: String,
        color: String,
        capacity: String,
        serial: String,
        imei: String,
        deviceValue: Number,
        officialWarrantyEnd: Date,
        images: [String],
        deviceCondition: { type: String, enum: ['New', 'Second-hand'], default: 'New' },
        inspectionResult: [{
            item: String,
            status: String,
            description: String,
            imageUrl: String
        }]
    },
    package: {
        plan: String,
        price: Number,
        basePrice: Number,
        coverageCap: Number,
        maxLimitSnapshot: Number,
        minDeviceValue: Number,
        maxDeviceValue: Number
    },
    warrantyDates: {
        start: Date,
        end: Date
    },
    payment: {
        method: String,
        status: { type: String, default: 'Pending' },
        paidDate: Date,
        paidCash: Number,
        paidTransfer: Number,
        refId: String,
        schedule: [{
            installmentNo: Number,
            amount: Number,
            dueDate: Date,
            graceDate: Date,
            status: { type: String, default: 'Pending' },
            paidDate: Date,
            paidCash: Number,
            paidTransfer: Number,
            refId: String,
            callStatus: { type: String, default: 'Not Called' },
            calledDate: Date,
            calledBy: String,
            callRemark: String
        }]
    },
    financeDetails: {
        type: new mongoose.Schema({
            financeDueDay: Number,
            financeMonths: Number,
            provider: { type: String },
            downPayment: Number,
            monthlyAmount: Number,
            financedAmount: Number
        }, { _id: false }),
        default: undefined
    },
    approvalStatus: {
        type: String,
        enum: ['pending', 'approved', 'Approved_Unpaid', 'Approved_Paid', 'rejected', 'needs_correction'],
        default: 'pending'
    },
    approver: String,
    approvalDate: Date,
    rejectReason: String,
    rejectBy: String,
    rejectDate: Date,
    claimStatus: { type: String, default: 'normal', enum: ['normal', 'pending', 'completed'] },
    reChecked: { type: Boolean, default: false },
    reCheckedAt: Date,
    forceExpired: { type: Boolean, default: false },
    originalEndDate: { type: Date, default: null },
    forceExpireReason: { type: String, default: '' },
    forceExpiredBy: { type: String, default: '' },
    forceExpiredAt: { type: Date, default: null },
    editHistory: [{
        editedBy: String,
        editedAt: { type: Date, default: Date.now },
        changes: String
    }]
}, { timestamps: true });

WarrantySchema.virtual('maxLimit').get(function () {
    if (Number.isFinite(Number(this.package?.maxLimitSnapshot)) && Number(this.package.maxLimitSnapshot) > 0) {
        return Math.floor(Number(this.package.maxLimitSnapshot));
    }
    const basePrice = Number(this.device?.deviceValue ?? this.devicePrice ?? 0);
    if (Number.isFinite(Number(this.package?.coverageCap)) && Number(this.package.coverageCap) > 0) {
        return Math.floor(Math.min(basePrice, Number(this.package.coverageCap)));
    }
    const caps = {
        'Package 1': 5000, 'Package 2': 10000, 'Package 3': 15000, 'Package 4': 20000, 'Package 5': 25000,
        'Package 6': 30000, 'Package 7': 35000, 'Package 8': 40000, 'Package 9': 45000, 'Package 10': 50000
    };
    const cap = caps[this.package?.plan] || Infinity;
    return Math.floor(Math.min(basePrice, cap));
});

WarrantySchema.virtual('currentLimit').get(function () {
    const maxLimit = Number(this.maxLimit ?? 0);
    const paid = Number(this.installmentsPaid ?? 1);
    if (paid >= 3) return Math.floor(maxLimit * 1.0);
    if (paid === 2) return Math.floor(maxLimit * 0.30);
    return Math.floor(maxLimit * 0.10);
});

WarrantySchema.virtual('remainingLimit').get(function () {
    const used = Number(this.usedCoverage ?? 0);
    const current = Number(this.currentLimit ?? 0);
    return Math.max(0, current - used);
});

WarrantySchema.set('toJSON', { virtuals: true });
WarrantySchema.set('toObject', { virtuals: true });

const Warranty = mongoose.model('Warranty', WarrantySchema);

async function expireWarrantyIfNoRemaining(warrantyId) {
    if (!warrantyId) return;
    const w = await Warranty.findById(warrantyId);
    if (!w) return;
    const remaining = Number(w.remainingLimit ?? 0);
    if (Number.isFinite(remaining) && remaining <= 0) {
        const hasOpenClaim = await mongoose.model('Claim').exists({
            warrantyId: w._id,
            status: { $in: ['รอเคลม', 'รอการตัดสินใจจากลูกค้า'] }
        });
        await Warranty.findByIdAndUpdate(w._id, {
            'warrantyDates.end': new Date(),
            claimStatus: hasOpenClaim ? 'pending' : 'completed'
        });
    }
}

// Member Schema
const MemberSchema = new mongoose.Schema({
    memberId: { type: String, unique: true, index: true, required: true },
    citizenId: { type: String, unique: true, index: true },
    prefix: { type: String },
    firstName: { type: String, required: true },
    lastName: { type: String, required: true },
    firstNameEn: { type: String },
    lastNameEn: { type: String },
    phone: { type: String, unique: true, index: true, required: true },
    birthdate: { type: Date },
    gender: { type: String },
    address: { type: String },
    idCardAddress: { type: String },
    shippingAddress: { type: String },
    postalCode: { type: String },
    issueDate: { type: Date },
    expiryDate: { type: Date },
    facebook: { type: String },
    facebookLink: { type: String },
    photo: { type: String }, // Base64 encoded image string from Smart Card
    idCardImage: { type: String }, // URL of uploaded ID card image (Cloudinary)
    knowFrom: { type: String },
    knowFromOther: { type: String },
    createdBy: { type: String, default: '-' },
    editHistory: [{
        changedAt: { type: Date, default: Date.now },
        changedBy: { type: String, default: 'ไม่ระบุ' },
        username: { type: String, default: '' },
        role: { type: String, default: '-' },
        changes: [{
            field: String,
            label: String,
            before: mongoose.Schema.Types.Mixed,
            after: mongoose.Schema.Types.Mixed
        }]
    }]
}, { timestamps: true });

const Member = mongoose.model('Member', MemberSchema);

// Shop Schema
const ShopSchema = new mongoose.Schema({
    shopId: { type: String, unique: true, index: true, required: true },
    shopName: { type: String, required: true },
    location: { type: String }
}, { timestamps: true });
const Shop = mongoose.model('Shop', ShopSchema);

// Staff Schema
const StaffSchema = new mongoose.Schema({
    staffId: { type: String, unique: true },
    staffName: String,
    staffPosition: String,
    shopName: { type: String, default: '' },
    username: { type: String, unique: true, index: true },
    password: { type: String, required: true },
    role: { type: String, enum: ['sales', 'approver', 'finance', 'admin'], default: 'sales' },
    status: { type: String, enum: ['active', 'suspended'], default: 'active' }
}, { timestamps: true });

const Staff = mongoose.model('Staff', StaffSchema);

// Finance Company Schema
const FinanceCompanySchema = new mongoose.Schema({
    companyId: { type: String, unique: true, index: true, required: true },
    name: { type: String, required: true },
    status: { type: String, enum: ['active', 'suspended'], default: 'active' }
}, { timestamps: true });

const FinanceCompany = mongoose.model('FinanceCompany', FinanceCompanySchema);

// Claim Schema
const ClaimSchema = new mongoose.Schema({
    claimId: { type: String, unique: true, index: true },
    warrantyId: { type: mongoose.Schema.Types.ObjectId, ref: 'Warranty' },
    policyNumber: String,
    memberId: String,
    claimShopName: String,
    customerName: String,
    customerPhone: String,
    deviceModel: String,
    devicePowerState: { type: String, enum: ['on', 'off'], default: 'on' },
    imei: String,
    serialNumber: String,
    color: String,
    claimDate: { type: Date, default: Date.now },
    symptoms: String,
    images: [String],
    staffName: String,
    returnMethod: { type: String, enum: ['pickup', 'delivery'] },
    pickupBranch: String,
    deliveryAddressType: { type: String, enum: ['card', 'memberShipping', 'new', 'original'] },
    deliveryAddressDetail: String,
    customerSignature: String,
    staffSignature: String,
    managerSignature: String,
    status: { type: String, default: 'รอเคลม', enum: ['รอเคลม', 'รับเครื่องแล้ว', 'รอการตัดสินใจจากลูกค้า', 'ลูกค้าสละสิทธิ์เครื่อง'] },
    totalCost: { type: Number, default: 0 },
    excessCost: { type: Number, default: 0 },
    refundAmount: { type: Number, default: 0 },
    customerDecision: { type: String, default: '' },
    completedReturnMethod: { type: String, enum: ['pickup', 'delivery'] },
    completedReturnBranch: String,
    completedDeliveryAddressType: { type: String, enum: ['card', 'memberShipping', 'new', 'original'] },
    completedDeliveryAddressDetail: String,
    pickupDate: Date,
    updates: [{
        step: Number,
        title: String,
        date: { type: Date, default: Date.now },
        cost: { type: Number, default: 0 },
        costItems: [{
            label: { type: String, default: '' },
            amount: { type: Number, default: 0 },
            evidenceUrl: { type: String, default: '' }
        }],
        centerName: { type: String, default: '' },
        centerLocation: { type: String, default: '' },
        centerPhone: { type: String, default: '' },
        technicianName: { type: String, default: '' },
        technicianPhone: { type: String, default: '' },
        images: [String],
        evidenceImages: [String],
        recordedBy: { type: String, default: '' },
        payments: [{
            amount: { type: Number, default: 0 },
            paidDate: { type: Date, default: Date.now },
            note: { type: String, default: '' },
            recordedBy: { type: String, default: '' },
            createdAt: { type: Date, default: Date.now }
        }]
    }],
    deviceCondition: {
        exterior: { status: { type: String, default: '' }, reason: { type: String, default: '' } },
        screen: { status: { type: String, default: '' }, reason: { type: String, default: '' } },
        assembly: { status: { type: String, default: '' }, reason: { type: String, default: '' } },
        appleLogo: { status: { type: String, default: '' }, reason: { type: String, default: '' } },
        buttons: { status: { type: String, default: '' }, reason: { type: String, default: '' } },
        chargingPort: { status: { type: String, default: '' }, reason: { type: String, default: '' } },
        simTray: { status: { type: String, default: '' }, reason: { type: String, default: '' } },
        imeiMatch: { status: { type: String, default: '' }, reason: { type: String, default: '' } },
        modelMatch: { status: { type: String, default: '' }, reason: { type: String, default: '' } },
        screenTouch: { status: { type: String, default: '' }, reason: { type: String, default: '' } },
        faceIdTouchId: { status: { type: String, default: '' }, reason: { type: String, default: '' } },
        cameras: { status: { type: String, default: '' }, reason: { type: String, default: '' } },
        speakerMic: { status: { type: String, default: '' }, reason: { type: String, default: '' } },
        connectivity: { status: { type: String, default: '' }, reason: { type: String, default: '' } },
        battery: { status: { type: String, default: '' }, reason: { type: String, default: '' } },
        warrantyVoid: { status: { type: String, default: '' }, reason: { type: String, default: '' } },
        other: { status: { type: String, default: '' }, reason: { type: String, default: '' } }
    }
}, { timestamps: true });

const Claim = mongoose.model('Claim', ClaimSchema);

// FinanceTransaction Schema
const FinanceTransactionSchema = new mongoose.Schema({
    transactionDate: { type: Date, default: Date.now },
    policyNumber: { type: String, index: true },
    customerName: String,
    actionType: String,
    paymentMethod: String,
    cashReceived: { type: Number, default: 0 },
    transferAmount: { type: Number, default: 0 },
    changeAmount: { type: Number, default: 0 },
    netTotal: { type: Number, default: 0 },
    fullRevenue: { type: Number },
    financedAmount: { type: Number },
    financeDisplay: { type: String },
    financeProvider: { type: String },
    financeReceived: { type: Boolean, default: false },
    financeReceivedDate: { type: Date },
    receivedAsCash: { type: Boolean, default: false },
    branch: String,
    evidenceUrl: String,
    evidenceUrls: [String],
    recordedBy: String,
    expensePayments: [{
        amount: { type: Number, default: 0 },
        paidDate: { type: Date, default: Date.now },
        note: { type: String, default: '' },
        recordedBy: { type: String, default: '' },
        createdAt: { type: Date, default: Date.now }
    }]
}, { timestamps: true });

const FinanceTransaction = mongoose.model('FinanceTransaction', FinanceTransactionSchema);

// AuditLog Schema - Enhanced Enterprise Audit Log System
const AuditLogSchema = new mongoose.Schema({
    // ข้อมูลผู้ใช้งาน / พนักงาน (Staff Identity)
    staffId: { type: String, default: '', index: true },
    username: { type: String, default: '', index: true },
    staffName: { type: String, default: 'System' },
    role: { type: String, default: '', index: true },
    shopName: { type: String, default: '', index: true },
    ipAddress: { type: String, default: '' },
    userAgent: { type: String, default: '' },

    // โมดูลและประเภทการกระทำ (Module & Action)
    module: { 
        type: String, 
        default: 'SYSTEM',
        index: true 
    },
    actionType: { 
        type: String, 
        default: 'UPDATE',
        index: true 
    },
    action: { type: String, required: true },
    detail: { type: String, required: true },

    // ข้อมูลเป้าหมายที่ถูกกระทำ (Target Reference)
    targetId: { type: String, default: '', index: true },
    targetType: { type: String, default: '' },

    // บันทึกการเปลี่ยนแปลง (Diff & Metadata Snapshot)
    metadata: { type: mongoose.Schema.Types.Mixed, default: null },
    changes: {
        before: { type: mongoose.Schema.Types.Mixed, default: null },
        after: { type: mongoose.Schema.Types.Mixed, default: null }
    },

    timestamp: { type: Date, default: Date.now, index: true }
}, { timestamps: true });

// Composite Indexes เพื่อความเร็วสูงในการค้นหา
AuditLogSchema.index({ module: 1, timestamp: -1 });
AuditLogSchema.index({ staffId: 1, timestamp: -1 });
AuditLogSchema.index({ username: 1, timestamp: -1 });
AuditLogSchema.index({ actionType: 1, timestamp: -1 });
AuditLogSchema.index({ targetId: 1, timestamp: -1 });

const AuditLog = mongoose.model('AuditLog', AuditLogSchema);

// Deposit Schema (การมัดจำ)
const DepositSchema = new mongoose.Schema({
    transactionDate: { type: Date, default: Date.now },
    customerFirstName: { type: String, required: true },
    customerLastName: { type: String, required: true },
    customerPhone: { type: String, required: true },
    deviceType: { type: String, required: true },
    deviceModel: { type: String, required: true },
    deviceDate: { type: Date, required: true },
    depositAmount: { type: Number, required: true },
    paymentMethod: { type: String, enum: ['เงินสด', 'โอนเงิน', 'โอนและสด'], default: 'โอนเงิน' },
    cashAmount: { type: Number, default: 0 },
    transferAmount: { type: Number, default: 0 },
    shopBranch: { type: String, required: true },
    staffName: { type: String, required: true },
    evidenceUrl: { type: String },
    status: { type: String, enum: ['Active', 'Completed', 'Cancelled'], default: 'Active' },
    remark: { type: String, default: '' }
}, { timestamps: true });

const Deposit = mongoose.model('Deposit', DepositSchema);

// ManualExpense Schema (รายจ่ายที่บันทึกเอง)
const ManualExpenseSchema = new mongoose.Schema({
    expenseDate: { type: Date, required: true },
    category: { type: String, required: true },
    title: { type: String, required: true },
    amount: { type: Number, required: true },
    note: { type: String, default: '' },
    receiptUrl: { type: String, default: '' },
    recordedBy: { type: String, required: true }
}, { timestamps: true });

const ManualExpense = mongoose.model('ManualExpense', ManualExpenseSchema);

// ExpenseCategory Schema (หมวดหมู่รายจ่ายบริหาร)
const ExpenseCategorySchema = new mongoose.Schema({
    name: { type: String, required: true, unique: true }
}, { timestamps: true });
const ExpenseCategory = mongoose.model('ExpenseCategory', ExpenseCategorySchema);

// AdminExpense Schema (รายจ่ายบริหาร)
const AdminExpenseSchema = new mongoose.Schema({
    expenseDate: { type: Date, required: true },
    category: { type: String, required: true },
    title: { type: String, required: true },
    amount: { type: Number, required: true },
    recordedBy: { type: String, required: true }
}, { timestamps: true });
const AdminExpense = mongoose.model('AdminExpense', AdminExpenseSchema);

// Universal Helper function สำหรับบันทึก Audit Log อย่างละเอียด ทุกการเคลื่อนไหว
async function recordAuditLog(req, {
    module = 'SYSTEM',
    actionType = 'UPDATE',
    action,
    detail,
    targetId = '',
    targetType = '',
    metadata = null,
    changes = null,
    staffOverride = null
} = {}) {
    try {
        let staffId = '';
        let username = '';
        let staffName = 'System';
        let role = '';
        let shopName = '';
        let ipAddress = '';
        let userAgent = '';

        if (req) {
            // ดึง IP Address ของเครื่องที่ทำรายการ
            const forwarded = req.headers['x-forwarded-for'];
            ipAddress = (forwarded ? forwarded.split(',')[0].trim() : req.socket?.remoteAddress) || '';
            userAgent = req.headers['user-agent'] || '';

            // ดึงข้อมูลพนักงานจาก Custom Headers
            staffId = req.headers['x-staff-id'] || '';
            username = req.headers['x-staff-username'] || '';
            if (req.headers['x-staff-name']) {
                try {
                    staffName = decodeURIComponent(req.headers['x-staff-name']);
                } catch (_) {
                    staffName = req.headers['x-staff-name'];
                }
            }
            role = req.headers['x-user-role'] || '';
            if (req.headers['x-shop-name']) {
                try {
                    shopName = decodeURIComponent(req.headers['x-shop-name']);
                } catch (_) {
                    shopName = req.headers['x-shop-name'];
                }
            }

            // Fallback จาก Request Body หากไม่มีใน Headers
            if (!staffName || staffName === 'System') {
                staffName = req.body?.staffName || req.body?.recordedBy || req.body?.approver || req.body?.rejectBy || staffName;
            }
            if (!role) {
                role = req.body?.role || '';
            }
            if (!shopName) {
                shopName = req.body?.shopName || req.body?.shopBranch || '';
            }
            if (!username) {
                username = req.body?.username || '';
            }
        }

        // กรณีมีการส่ง staffOverride เจาะจง
        if (staffOverride) {
            if (staffOverride.staffId) staffId = staffOverride.staffId;
            if (staffOverride.username) username = staffOverride.username;
            if (staffOverride.staffName) staffName = staffOverride.staffName;
            if (staffOverride.role) role = staffOverride.role;
            if (staffOverride.shopName) shopName = staffOverride.shopName;
        }

        const logDoc = new AuditLog({
            staffId: String(staffId || ''),
            username: String(username || ''),
            staffName: String(staffName || 'System'),
            role: String(role || ''),
            shopName: String(shopName || ''),
            ipAddress: String(ipAddress || ''),
            userAgent: String(userAgent || ''),
            module: String(module || 'SYSTEM'),
            actionType: String(actionType || 'UPDATE'),
            action: String(action || 'Activity'),
            detail: String(detail || ''),
            targetId: String(targetId || ''),
            targetType: String(targetType || ''),
            metadata: metadata || null,
            changes: changes || null,
            timestamp: new Date()
        });

        await logDoc.save();
    } catch (err) {
        console.error('Failed to save audit log:', err.message);
    }
}

// Backward-compatible wrapper สำหรับจุดเดิมที่เรียกใช้ logAction
async function logAction(action, detail, staffName, module = 'SYSTEM', actionType = 'UPDATE', targetId = '', targetType = '') {
    try {
        await recordAuditLog(null, {
            module,
            actionType,
            action,
            detail,
            targetId,
            targetType,
            staffOverride: {
                staffName: staffName || 'System'
            }
        });
    } catch (err) {
        console.error('Failed in logAction wrapper:', err.message);
    }
}

// InstallmentPlan Schema
const InstallmentPlanSchema = new mongoose.Schema({
    tierName: { type: String },
    minDeviceValue: { type: Number, required: true },
    maxDeviceValue: { type: Number, required: true },
    packagePrice: { type: Number, required: true },
    downPayment: { type: Number, required: true, default: 0 },
    financedAmount: { type: Number },
    installmentPlans: [{
        months: { type: Number },
        monthlyAmount: { type: Number }
    }],
    threeInstallments: {
        inst1: { type: Number },
        inst2: { type: Number },
        inst3: { type: Number },
        isCustom: { type: Boolean, default: false }
    },
    isActive: { type: Boolean, default: true },
    order: { type: Number, default: 0 },
    updatedBy: { type: String },
    updatedAt: { type: Date, default: Date.now }
}, { collection: 'installmentPlans' });
const InstallmentPlan = mongoose.model('InstallmentPlan', InstallmentPlanSchema);

// HqSettlement Schema (บันทึกรับเงินโอน/เงินสดจากสำนักงานใหญ่ SilminMobile / รับคืนเงินยืม)
const HqSettlementSchema = new mongoose.Schema({
    transferDate: { type: Date, required: true, default: Date.now },
    amount: { type: Number, required: true },
    channel: { type: String, default: 'โอนเงินเข้าบัญชี' },
    bankAccount: { type: String },
    cashReceiver: { type: String, default: '' },
    refNumber: { type: String },
    remark: { type: String },
    evidenceUrls: [String],
    evidenceUrl: { type: String },
    recordedBy: { type: String, required: true },
    sourceType: { type: String, enum: ['hq', 'loan_repay'], default: 'hq' },
    loanId: { type: mongoose.Schema.Types.ObjectId, ref: 'Loan' },
    borrowerName: { type: String },
    repaymentNo: { type: Number }
}, { timestamps: true });
const HqSettlement = mongoose.model('HqSettlement', HqSettlementSchema);

// Loan Schema (รายการบันทึกให้ยืมจากยอดรายรับ)
const LoanSchema = new mongoose.Schema({
    loanNumber: { type: String, unique: true, index: true },
    borrowerName: { type: String, required: true },
    borrowerType: { type: String, default: '-' },
    borrowerPhone: { type: String, default: '-' },
    loanDate: { type: Date, default: Date.now },
    dueDate: { type: Date },
    loanAmount: { type: Number, required: true },
    repaidAmount: { type: Number, default: 0 },
    remainingAmount: { type: Number, required: true },
    channel: { type: String, default: 'เงินสด' },
    bankAccount: { type: String, default: '' },
    cashReceiver: { type: String, default: '' },
    fundSource: { type: String, default: 'เงินสด' },
    branch: { type: String, default: '-' },
    reason: { type: String, required: true },
    evidenceUrls: [String],
    evidenceUrl: { type: String },
    approvedBy: { type: String, default: '-' },
    recordedBy: { type: String, required: true },
    status: { type: String, enum: ['active', 'partial', 'repaid', 'overdue'], default: 'active' },
    repayments: [{
        repaymentNo: Number,
        repaymentDate: { type: Date, default: Date.now },
        amount: Number,
        channel: { type: String, default: 'โอนเงินเข้าบัญชี' },
        cashReceiver: { type: String, default: '' },
        fundDestination: { type: String, default: '-' },
        evidenceUrls: [String],
        evidenceUrl: String,
        remark: String,
        recordedBy: String
    }],
    notes: { type: String, default: '' }
}, { timestamps: true });
const Loan = mongoose.model('Loan', LoanSchema);

// ClaimInventory Schema (คลังสินค้าเคลม - เครื่องที่ลูกค้าสละสิทธิ์ไม่ซ่อมและรับเงินชดเชย)
const ClaimInventorySchema = new mongoose.Schema({
    inventoryCode: { type: String, unique: true, index: true },
    sourceType: { type: String, enum: ['claim', 'manual'], default: 'claim' },
    claimRefId: { type: mongoose.Schema.Types.ObjectId, ref: 'Claim', default: null, index: true },
    claimId: { type: String, default: '' },
    policyNumber: { type: String, default: '' },
    customerName: { type: String, default: '' },
    customerPhone: { type: String, default: '' },
    claimShopName: { type: String, default: '' },
    refundAmount: { type: Number, default: 0 },

    deviceType: { type: String, default: '' },
    deviceModel: { type: String, required: true, trim: true },
    color: { type: String, default: '' },
    capacity: { type: String, default: '' },
    imei: { type: String, default: '' },
    serialNumber: { type: String, default: '' },
    symptoms: { type: String, default: '' },
    conditionNote: { type: String, default: '' },
    accessories: { type: String, default: '' },

    storageLocation: { type: String, default: '' },
    storageShelf: { type: String, default: '' },
    status: {
        type: String,
        enum: ['pending_storage', 'in_stock', 'repairing_or_parts', 'disposed'],
        default: 'in_stock',
        index: true
    },
    receivedDate: { type: Date, default: Date.now },
    receivedBy: { type: String, default: '' },

    disposalType: { type: String, default: '' },
    disposalAmount: { type: Number, default: 0 },
    disposalRecipient: { type: String, default: '' },
    disposalDate: { type: Date, default: null },

    notes: { type: String, default: '' },
    images: [String],

    movementHistory: [{
        date: { type: Date, default: Date.now },
        action: { type: String, default: '' },
        fromLocation: { type: String, default: '' },
        toLocation: { type: String, default: '' },
        fromStatus: { type: String, default: '' },
        toStatus: { type: String, default: '' },
        note: { type: String, default: '' },
        recordedBy: { type: String, default: 'System' }
    }],

    recordedBy: { type: String, default: 'System' }
}, { timestamps: true });
const ClaimInventory = mongoose.model('ClaimInventory', ClaimInventorySchema);

// ProductCatalog Schema (ประเภทสินค้า, รุ่นสินค้า, สีสินค้า, ความจุสินค้า)
const ProductCatalogSchema = new mongoose.Schema({
    category: {
        type: String,
        required: true,
        enum: ['type', 'model', 'color', 'capacity'],
        index: true
    },
    name: { type: String, required: true, trim: true },
    parentType: { type: String, trim: true, default: '' }, // สำหรับ category === 'model' ผูกกับ Product Type (เช่น 'iPhone' หรือ 'iPad')
    colorCode: { type: String, trim: true, default: '' },  // สำหรับ category === 'color' รหัสสี (เช่น #000000)
    sortOrder: { type: Number, default: 0 },
    status: { type: String, enum: ['active', 'inactive'], default: 'active' }
}, { timestamps: true });

ProductCatalogSchema.index({ category: 1, name: 1, parentType: 1 }, { unique: true });
const ProductCatalog = mongoose.model('ProductCatalog', ProductCatalogSchema);

// System Settings Schema (for system-wide configurations like LINE notification toggle)
const SystemSettingSchema = new mongoose.Schema({
    key: { type: String, unique: true, required: true },
    value: { type: mongoose.Schema.Types.Mixed },
    updatedBy: String,
    updatedAt: { type: Date, default: Date.now }
}, { timestamps: true });

const SystemSetting = mongoose.model('SystemSetting', SystemSettingSchema);

// ═══════════════════════════════════════════════════════════════════
// DEFAULT SYSTEM MENU PERMISSIONS
// ═══════════════════════════════════════════════════════════════════
const DEFAULT_SYSTEM_MENU_PERMISSIONS = [
    { id: 'nav-executive', name: 'แดชบอร์ด (ผู้บริหาร)', category: 'dashboard', roles: ['admin'], enabled: true, order: 1 },
    { id: 'nav-dashboard-sales', name: 'แดชบอร์ด (ฝ่ายขาย)', category: 'dashboard', roles: ['admin', 'sales'], enabled: true, order: 2 },
    { id: 'nav-dashboard-approver', name: 'แดชบอร์ด (ฝ่ายอนุมัติ)', category: 'dashboard', roles: ['admin', 'approver'], enabled: true, order: 3 },
    { id: 'nav-packages', name: 'แพ็กเกจ (รายการสัญญา)', category: 'operations', roles: ['admin', 'sales', 'approver', 'finance'], enabled: true, order: 4 },
    { id: 'nav-members', name: 'สมาชิก', category: 'operations', roles: ['admin', 'sales', 'approver', 'finance'], enabled: true, order: 5 },
    { id: 'nav-shops', name: 'ร้านค้า', category: 'operations', roles: ['admin'], enabled: true, order: 6 },
    { id: 'nav-claims', name: 'แจ้งเคลม', category: 'claims', roles: ['admin', 'sales'], enabled: true, order: 7 },
    { id: 'nav-tracking', name: 'ติดตามสถานะงานเคลม', category: 'claims', roles: ['admin', 'sales'], enabled: true, order: 8 },
    { id: 'nav-claim-inventory', name: 'คลังสินค้าเคลม', category: 'claims', roles: ['admin'], enabled: true, order: 9 },
    { id: 'nav-approval', name: 'อนุมัติสัญญา', category: 'claims', roles: ['admin', 'approver'], enabled: true, order: 10 },
    { id: 'nav-staff', name: 'จัดการพนักงาน', category: 'admin', roles: ['admin'], enabled: true, order: 11 },
    { id: 'nav-finance-companies', name: 'จัดการไฟแนนซ์', category: 'admin', roles: ['admin'], enabled: true, order: 12 },
    { id: 'nav-products', name: 'จัดการสินค้า', category: 'admin', roles: ['admin'], enabled: true, order: 13 },
    { id: 'nav-package-management', name: 'จัดการแพ็กเกจ', category: 'admin', roles: ['admin'], enabled: true, order: 14 },
    { id: 'nav-finance', name: 'การเงิน (Finance)', category: 'finance', roles: ['admin', 'approver', 'finance'], enabled: true, order: 15 },
    { id: 'nav-deposit', name: 'การมัดจำ', category: 'finance', roles: ['admin', 'sales', 'finance'], enabled: true, order: 16 },
    { id: 'nav-calculator', name: 'คำนวณราคา', category: 'tools', roles: ['admin', 'sales', 'approver', 'finance'], enabled: true, order: 17 },
    { id: 'nav-permissions', name: 'จัดการสิทธิ์เมนู', category: 'admin', roles: ['admin'], enabled: true, order: 18 },
    { id: 'nav-audit-logs', name: 'ประวัติการใช้งาน (Audit Log)', category: 'admin', roles: ['admin'], enabled: true, order: 19 }
];

// Helper function: ตรวจสอบข้อมูลอุปกรณ์ว่ามีอยู่ในระบบ "จัดการสินค้า" และเปิดใช้งานอยู่หรือไม่
async function validateProductCatalogFields({ type, model, color, capacity } = {}) {
    const catalogCount = await ProductCatalog.countDocuments({ status: 'active' });
    if (catalogCount === 0) return null; // If catalog is empty/unseeded, skip blocking

    if (type !== undefined && type !== null && String(type).trim() !== '') {
        const cleanType = String(type).trim();
        const typeRegex = new RegExp(`^${cleanType.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}$`, 'i');
        const typeExists = await ProductCatalog.exists({
            category: 'type',
            name: { $regex: typeRegex },
            status: 'active'
        });
        if (!typeExists) {
            return `ประเภทสินค้า "${type}" ไม่อยู่ในระบบจัดการสินค้า หรือถูกระงับการใช้งาน`;
        }
    }

    if (model !== undefined && model !== null && String(model).trim() !== '') {
        const cleanModel = String(model).trim();
        const modelRegex = new RegExp(`^${cleanModel.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}$`, 'i');
        const modelQuery = {
            category: 'model',
            name: { $regex: modelRegex },
            status: 'active'
        };

        if (type !== undefined && type !== null && String(type).trim() !== '') {
            const cleanType = String(type).trim();
            const parentRegex = new RegExp(`^${cleanType.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}$`, 'i');
            const matchingModel = await ProductCatalog.exists({
                ...modelQuery,
                parentType: { $regex: parentRegex }
            });
            if (!matchingModel) {
                const anyModel = await ProductCatalog.exists(modelQuery);
                if (!anyModel) {
                    return `รุ่นสินค้า "${model}" ไม่อยู่ในระบบจัดการสินค้า หรือถูกระงับการใช้งาน`;
                }
                return `รุ่นสินค้า "${model}" ไม่ตรงกับประเภทสินค้า "${type}"`;
            }
        } else {
            const modelExists = await ProductCatalog.exists(modelQuery);
            if (!modelExists) {
                return `รุ่นสินค้า "${model}" ไม่อยู่ในระบบจัดการสินค้า หรือถูกระงับการใช้งาน`;
            }
        }
    }

    if (color !== undefined && color !== null && String(color).trim() !== '') {
        const cleanColor = String(color).trim();
        const colorRegex = new RegExp(`^${cleanColor.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}$`, 'i');
        const colorExists = await ProductCatalog.exists({
            category: 'color',
            name: { $regex: colorRegex },
            status: 'active'
        });
        if (!colorExists) {
            return `สีสินค้า "${color}" ไม่อยู่ในระบบจัดการสินค้า หรือถูกระงับการใช้งาน`;
        }
    }

    if (capacity !== undefined && capacity !== null && String(capacity).trim() !== '') {
        const cleanCap = String(capacity).trim();
        const capRegex = new RegExp(`^${cleanCap.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}$`, 'i');
        const capExists = await ProductCatalog.exists({
            category: 'capacity',
            name: { $regex: capRegex },
            status: 'active'
        });
        if (!capExists) {
            return `ความจุสินค้า "${capacity}" ไม่อยู่ในระบบจัดการสินค้า หรือถูกระงับการใช้งาน`;
        }
    }

    return null;
}

// ═══════════════════════════════════════════════════════════════════
// FILTER HELPER FUNCTIONS
// ═══════════════════════════════════════════════════════════════════

function buildExpenseFilterMatch(query) {
    const match = {};
    const { search, startDate, endDate } = query || {};

    if (search) {
        const regex = { $regex: String(search), $options: 'i' };
        match.$or = [
            { claimId: regex },
            { customerName: regex },
            { customerPhone: regex },
            { policyNumber: regex },
            { deviceModel: regex },
            { 'updates.recordedBy': regex },
            { staffName: regex }
        ];
    }

    if (startDate) {
        match.__expenseDate = { ...(match.__expenseDate || {}), $gte: new Date(String(startDate)) };
    }
    if (endDate) {
        match.__expenseDate = { ...(match.__expenseDate || {}), $lte: new Date(String(endDate) + 'T23:59:59.999Z') };
    }

    return match;
}

// Build dynamic $match for Warranty queries from query params
function buildWarrantyFilterMatch(query, baseMatch = {}) {
    const match = { ...baseMatch };
    const { search, startDate, endDate, shopName } = query;

    if (shopName && shopName !== 'all') {
        match.shopName = shopName;
    }

    if (search) {
        const regex = { $regex: search, $options: 'i' };
        match.$or = [
            { 'customer.firstName': regex },
            { 'customer.lastName': regex },
            { 'customer.phone': regex },
            { policyNumber: regex },
            { memberId: regex },
            { 'device.imei': regex },
            { 'device.serial': regex },
            { shopName: regex }
        ];
    }
    if (startDate) {
        match.createdAt = { ...(match.createdAt || {}), $gte: new Date(startDate) };
    }
    if (endDate) {
        match.createdAt = { ...(match.createdAt || {}), $lte: new Date(endDate + 'T23:59:59.999Z') };
    }
    return match;
}

// Approval-only filters; other warranty screens keep their existing query behavior.
function buildApprovalWarrantyFilterMatch(query, baseMatch = {}) {
    const match = buildWarrantyFilterMatch(query, baseMatch);
    const { paymentMethod, financeProvider } = query;
    const financeMethods = ['finance', 'Finance'];

    if (paymentMethod === 'Full Payment' || paymentMethod === 'Installment') {
        match['payment.method'] = paymentMethod;
    } else if (paymentMethod === 'finance') {
        match['payment.method'] = { $in: financeMethods };
    }

    if (typeof financeProvider === 'string' && financeProvider && financeProvider !== 'all') {
        const providerConditions = financeProvider === '__easycare__'
            ? [{ 'payment.method': { $nin: financeMethods } }]
            : [
                { 'payment.method': { $in: financeMethods } },
                { 'financeDetails.provider': financeProvider }
            ];
        match.$and = [...(match.$and || []), ...providerConditions];
    }
    return match;
}

// Apply status filter logic for warranty dashboard view
function applyDashStatusFilter(match, dashStatus) {
    if (dashStatus && dashStatus !== 'all') {
        const now = new Date();
        if (dashStatus === 'active') {
            match.approvalStatus = { $in: ['approved', 'Approved_Paid', 'Approved_Unpaid'] };
            match['warrantyDates.end'] = { $gte: now };
            match.claimStatus = { $ne: 'pending' };
        } else if (dashStatus === 'expired') {
            match.approvalStatus = { $in: ['approved', 'Approved_Paid', 'Approved_Unpaid'] };
            match['warrantyDates.end'] = { ...(match['warrantyDates.end'] || {}), $lt: now };
            match.claimStatus = { $ne: 'pending' };
        } else if (dashStatus === 'approval_pending') {
            match.approvalStatus = 'pending';
        } else if (dashStatus === 'approval_approved') {
            match.approvalStatus = { $in: ['approved', 'Approved_Paid', 'Approved_Unpaid'] };
        } else if (dashStatus === 'approval_rejected') {
            match.approvalStatus = 'rejected';
        } else if (dashStatus === 'needs_correction') {
            match.approvalStatus = 'needs_correction';
        } else if (dashStatus === 'claim_pending') {
            match.claimStatus = 'pending';
        } else if (dashStatus === 'claim_completed') {
            match.claimStatus = 'completed';
        }
    }
    return match;
}

// Build dynamic $match for Claim queries from query params
function buildClaimFilterMatch(query, baseMatch = {}) {
    const match = { ...baseMatch };
    const { search, startDate, endDate } = query;

    if (search) {
        const regex = { $regex: search, $options: 'i' };
        match.$or = [
            { customerName: regex },
            { customerPhone: regex },
            { claimId: regex },
            { policyNumber: regex },
            { imei: regex },
            { deviceModel: regex },
            { claimShopName: regex },
            { staffName: regex }
        ];
    }
    if (startDate) {
        match.claimDate = { ...(match.claimDate || {}), $gte: new Date(startDate) };
    }
    if (endDate) {
        match.claimDate = { ...(match.claimDate || {}), $lte: new Date(endDate + 'T23:59:59.999Z') };
    }
    return match;
}

// API Routes


app.post('/api/public/customer/portal', async (req, res) => {
    try {
        const { idCard, memberId } = req.body || {};
        if (!idCard || !memberId) {
            return res.status(400).json({ success: false, message: 'กรุณาระบุเลขบัตรประชาชนและรหัสสมาชิก' });
        }

        try {
            await expireOverdueInstallments();
        } catch (e) {
            console.error('expireOverdueInstallments failed:', e);
        }

        const member = await Member.findOne({ citizenId: idCard, memberId }).lean();
        if (!member) {
            return res.status(404).json({ success: false, message: 'ไม่พบข้อมูลสมาชิก' });
        }

        const warranties = await Warranty.find({ memberId: member.memberId }).sort({ createdAt: -1 }).lean();
        const warrantyIds = warranties.map(w => w._id);

        const claims = warrantyIds.length
            ? await Claim.find({ warrantyId: { $in: warrantyIds } }).sort({ createdAt: -1 }).lean()
            : [];

        return res.json({ success: true, member, warranties, claims });
    } catch (err) {
        return res.status(500).json({ success: false, message: err.message });
    }
});

app.get('/api/finance/expenses', async (req, res) => {
    try {
        const baseMatch = buildExpenseFilterMatch(req.query);

        const pipeline = [
            {
                $project: {
                    claimId: 1,
                    policyNumber: 1,
                    customerName: 1,
                    customerPhone: 1,
                    deviceModel: 1,
                    claimShopName: 1,
                    claimDate: 1,
                    claimDate: 1,
                    totalCost: 1,
                    status: 1,
                    staffName: 1,
                    updates: 1
                }
            },
            {
                $facet: {
                    updateExpenses: [
                        { $unwind: { path: '$updates', includeArrayIndex: '__updateIdx', preserveNullAndEmptyArrays: false } },
                        {
                            $addFields: {
                                __expenseDate: '$updates.date',
                                __expenseAmount: { $ifNull: ['$updates.cost', 0] }
                            }
                        },
                        { $match: { __expenseAmount: { $gt: 0 } } },
                        { $match: { 'updates.title': { $ne: 'ลูกค้าตกลงรับเครื่องคืนและชำระเงินส่วนต่าง' } } },
                        { $match: { $or: [{ 'updates.title': { $not: /\(เกินวงเงิน\)/ } }, { status: { $ne: 'ลูกค้าสละสิทธิ์เครื่อง' } }] } },
                        ...(Object.keys(baseMatch).length > 0 ? [{ $match: baseMatch }] : []),
                        {
                            $project: {
                                _id: 0,
                                claimDocId: '$_id',
                                updateId: '$updates._id',
                                updateIndex: '$__updateIdx',
                                expenseDate: '$__expenseDate',
                                claimId: 1,
                                policyNumber: 1,
                                customerName: 1,
                                deviceModel: 1,
                                claimShopName: 1,
                                expenseTitle: { $ifNull: ['$updates.title', 'ค่าใช้จ่าย'] },
                                costItems: { $ifNull: ['$updates.costItems', []] },
                                evidenceImages: { $ifNull: ['$updates.evidenceImages', []] },
                                payments: { $ifNull: ['$updates.payments', []] },
                                amount: '$__expenseAmount',
                                centerName: { $ifNull: ['$updates.centerName', ''] },
                                recordedBy: {
                                    $cond: {
                                        if: { $gt: [{ $strLenCP: { $ifNull: ['$updates.recordedBy', ''] } }, 0] },
                                        then: '$updates.recordedBy',
                                        else: {
                                            $cond: {
                                                if: { $gt: [{ $strLenCP: { $ifNull: ['$staffName', ''] } }, 0] },
                                                then: '$staffName',
                                                else: '-'
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    ]
                }
            },
            {
                $project: {
                    expenses: { $concatArrays: ['$updateExpenses'] }
                }
            },
            { $unwind: { path: '$expenses', preserveNullAndEmptyArrays: false } },
            { $replaceRoot: { newRoot: '$expenses' } },
            { $sort: { expenseDate: -1 } }
        ];

        const computeExpensePaymentMeta = (totalAmt, rawPayments) => {
            const total = Number(totalAmt || 0);
            const payments = Array.isArray(rawPayments) ? rawPayments : [];
            const paidAmount = payments.reduce((sum, p) => sum + Number(p.amount || 0), 0);
            const remainingAmount = Math.max(0, total - paidAmount);
            let paymentStatus = 'unpaid';
            if (paidAmount >= total && total > 0) paymentStatus = 'paid';
            else if (paidAmount > 0) paymentStatus = 'partial';

            let lastPaidDate = null;
            payments.forEach(p => {
                if (p && p.paidDate) {
                    const dt = new Date(p.paidDate);
                    if (!isNaN(dt.getTime()) && (!lastPaidDate || dt > lastPaidDate)) {
                        lastPaidDate = dt;
                    }
                }
            });
            return { payments, paidAmount, remainingAmount, paymentStatus, lastPaidDate };
        };

        let rows = await Claim.aggregate(pipeline);
        rows = (Array.isArray(rows) ? rows : []).map(r => {
            if (Array.isArray(r.costItems) && r.costItems.length > 0) {
                const breakdown = r.costItems.map(ci => `${ci.label || 'ค่าใช้จ่าย'}: ${Number(ci.amount || 0).toLocaleString()}฿`).join(', ');
                r.expenseTitle = `${r.expenseTitle || 'ค่าใช้จ่าย'} (${breakdown})`;
            }
            const evSet = new Set();
            if (Array.isArray(r.costItems)) {
                r.costItems.forEach(ci => {
                    if (ci && ci.evidenceUrl) evSet.add(String(ci.evidenceUrl).trim());
                });
            }
            if (Array.isArray(r.evidenceImages)) {
                r.evidenceImages.forEach(url => {
                    if (url) evSet.add(String(url).trim());
                });
            }
            const evidenceUrls = Array.from(evSet).filter(Boolean);
            const payMeta = computeExpensePaymentMeta(r.amount, r.payments);
            return {
                ...r,
                evidenceUrls,
                receiptUrl: evidenceUrls[0] || '',
                source: 'claim',
                ...payMeta
            };
        });

        // Fetch refund transactions and map them to match the expense schema
        const refundTxQuery = { actionType: 'คืนเงินชดเชยสละสิทธิ์เครื่อง' };
        if (req.query.startDate) {
            refundTxQuery.transactionDate = { ...(refundTxQuery.transactionDate || {}), $gte: new Date(String(req.query.startDate)) };
        }
        if (req.query.endDate) {
            refundTxQuery.transactionDate = { ...(refundTxQuery.transactionDate || {}), $lte: new Date(String(req.query.endDate) + 'T23:59:59.999Z') };
        }
        if (req.query.search) {
            const regex = { $regex: String(req.query.search), $options: 'i' };
            refundTxQuery.$or = [
                { policyNumber: regex },
                { customerName: regex },
                { actionType: regex },
                { recordedBy: regex }
            ];
        }
        // Simplified mapping for refund transactions
        const refundRows = await FinanceTransaction.find(refundTxQuery).lean();
        const formattedRefunds = refundRows.map(tx => {
            const amt = Math.abs(tx.netTotal);
            const payMeta = computeExpensePaymentMeta(amt, tx.expensePayments);
            const evSet = new Set();
            if (Array.isArray(tx.evidenceUrls)) {
                tx.evidenceUrls.forEach(u => { if (u) evSet.add(String(u).trim()); });
            }
            if (tx.evidenceUrl) evSet.add(String(tx.evidenceUrl).trim());
            const evidenceUrls = Array.from(evSet).filter(Boolean);
            return {
                txId: tx._id,
                source: 'refund',
                expenseDate: tx.transactionDate,
                claimId: '-',
                policyNumber: tx.policyNumber || '-',
                customerName: tx.customerName || '-',
                deviceModel: '-',
                claimShopName: '-',
                expenseTitle: tx.actionType,
                amount: amt,
                centerName: '-',
                evidenceUrls,
                receiptUrl: evidenceUrls[0] || '',
                recordedBy: tx.recordedBy || '-',
                ...payMeta
            };
        });

        rows = [...rows, ...formattedRefunds];

        // Fetch manual expenses
        const manualQuery = {};
        if (req.query.startDate) {
            manualQuery.expenseDate = { ...(manualQuery.expenseDate || {}), $gte: new Date(String(req.query.startDate)) };
        }
        if (req.query.endDate) {
            manualQuery.expenseDate = { ...(manualQuery.expenseDate || {}), $lte: new Date(String(req.query.endDate) + 'T23:59:59.999Z') };
        }
        if (req.query.search) {
            const regex = { $regex: String(req.query.search), $options: 'i' };
            manualQuery.$or = [
                { title: regex },
                { category: regex },
                { note: regex },
                { recordedBy: regex }
            ];
        }
        const manualRows = await ManualExpense.find(manualQuery).lean();
        const formattedManual = manualRows.map(m => ({
            _id: m._id,
            id: m._id,
            expenseDate: m.expenseDate,
            claimId: '-',
            policyNumber: '-',
            customerName: '-',
            deviceModel: '-',
            claimShopName: '-',
            expenseTitle: m.title,
            centerName: m.category,
            category: m.category,
            amount: m.amount,
            source: 'manual',
            note: m.note || '',
            receiptUrl: m.receiptUrl || '',
            evidenceUrls: m.receiptUrl ? [String(m.receiptUrl).trim()] : [],
            recordedBy: m.recordedBy || '-'
        }));

        rows = [...rows, ...formattedManual].sort((a, b) => new Date(b.expenseDate) - new Date(a.expenseDate));

        res.json(rows);
    } catch (err) {
        res.status(500).json({ message: err.message });
    }
});

// บันทึกการจ่ายเงินสำหรับรายจ่ายเคลม (รองรับการแบ่งจ่ายหลายครั้ง + ระบุวันที่จ่าย)
app.post('/api/finance/expenses/pay', async (req, res) => {
    try {
        const { source, claimDocId, claimId, updateId, updateIndex, txId, amount, paidDate, note, staffName } = req.body || {};
        const payAmt = Number(amount || 0);
        if (!Number.isFinite(payAmt) || payAmt <= 0) {
            return res.status(400).json({ success: false, message: 'กรุณาระบุจำนวนเงินที่จ่ายให้ถูกต้อง (มากกว่า 0)' });
        }
        const dateObj = paidDate ? new Date(paidDate) : new Date();
        if (isNaN(dateObj.getTime())) {
            return res.status(400).json({ success: false, message: 'รูปแบบวันที่จ่ายไม่ถูกต้อง' });
        }

        if (source === 'refund') {
            if (!txId) return res.status(400).json({ success: false, message: 'ไม่พบรหัสรายการเงินชดเชย' });
            const tx = await FinanceTransaction.findById(txId);
            if (!tx) return res.status(404).json({ success: false, message: 'ไม่พบรายการเงินชดเชยในระบบ' });

            const totalCost = Math.abs(Number(tx.netTotal || 0));
            const existingPayments = Array.isArray(tx.expensePayments) ? tx.expensePayments : [];
            const paidSoFar = existingPayments.reduce((s, p) => s + Number(p.amount || 0), 0);
            const remaining = Math.max(0, totalCost - paidSoFar);

            if (payAmt > remaining + 0.01) {
                return res.status(400).json({ success: false, message: `จำนวนเงินที่จ่าย (${payAmt.toLocaleString()} ฿) เกินยอดคงเหลือค้างจ่าย (${remaining.toLocaleString()} ฿)` });
            }

            tx.expensePayments.push({
                amount: payAmt,
                paidDate: dateObj,
                note: String(note || '').trim(),
                recordedBy: String(staffName || 'System').trim(),
                createdAt: new Date()
            });
            await tx.save();

            await logAction(
                'Pay Claim Expense (Refund)',
                `บันทึกจ่ายเงินชดเชยสละสิทธิ์เครื่อง สัญญา ${tx.policyNumber || '-'} จำนวน ${payAmt.toLocaleString()} บาท (วันที่จ่าย: ${dateObj.toISOString().split('T')[0]})`,
                staffName || 'System'
            );
            return res.json({ success: true, message: 'บันทึกการจ่ายเงินเรียบร้อยแล้ว' });
        }

        // Default: source === 'claim'
        let claim = null;
        if (claimDocId) {
            claim = await Claim.findById(claimDocId);
        }
        if (!claim && claimId && claimId !== '-') {
            claim = await Claim.findOne({ claimId: String(claimId) });
        }
        if (!claim) {
            return res.status(404).json({ success: false, message: 'ไม่พบข้อมูลงานเคลมของรายการนี้' });
        }

        let targetUpdate = null;
        if (updateId && Array.isArray(claim.updates)) {
            targetUpdate = claim.updates.find(u => u && u._id && String(u._id) === String(updateId));
        }
        if (!targetUpdate && typeof updateIndex === 'number' && Array.isArray(claim.updates) && claim.updates[updateIndex]) {
            targetUpdate = claim.updates[updateIndex];
        }
        if (!targetUpdate) {
            return res.status(404).json({ success: false, message: 'ไม่พบรายการค่าใช้จ่ายในงานเคลมนี้' });
        }

        const totalCost = Number(targetUpdate.cost || 0);
        if (!Array.isArray(targetUpdate.payments)) {
            targetUpdate.payments = [];
        }
        const paidSoFar = targetUpdate.payments.reduce((s, p) => s + Number(p.amount || 0), 0);
        const remaining = Math.max(0, totalCost - paidSoFar);

        if (payAmt > remaining + 0.01) {
            return res.status(400).json({ success: false, message: `จำนวนเงินที่จ่าย (${payAmt.toLocaleString()} ฿) เกินยอดคงเหลือค้างจ่าย (${remaining.toLocaleString()} ฿)` });
        }

        targetUpdate.payments.push({
            amount: payAmt,
            paidDate: dateObj,
            note: String(note || '').trim(),
            recordedBy: String(staffName || 'System').trim(),
            createdAt: new Date()
        });

        claim.markModified('updates');
        await claim.save();

        await logAction(
            'Pay Claim Expense',
            `บันทึกจ่ายค่ารายจ่ายเคลม ${claim.claimId || '-'} (${targetUpdate.title || 'ค่าซ่อม'}) จำนวน ${payAmt.toLocaleString()} บาท (วันที่จ่าย: ${dateObj.toISOString().split('T')[0]})`,
            staffName || 'System'
        );

        return res.json({ success: true, message: 'บันทึกการจ่ายเงินเรียบร้อยแล้ว' });
    } catch (err) {
        console.error('POST /api/finance/expenses/pay error:', err);
        return res.status(500).json({ success: false, message: err.message });
    }
});

// แก้ไขรายการจ่ายเงินของรายจ่ายเคลม
app.put('/api/finance/expenses/pay', async (req, res) => {
    try {
        const { source, claimDocId, claimId, updateId, updateIndex, txId, paymentId, paymentIndex, amount, paidDate, note, staffName } = req.body || {};
        const payAmt = Number(amount || 0);
        if (!Number.isFinite(payAmt) || payAmt <= 0) {
            return res.status(400).json({ success: false, message: 'กรุณาระบุจำนวนเงินที่จ่ายให้ถูกต้อง (มากกว่า 0)' });
        }
        const dateObj = paidDate ? new Date(paidDate) : new Date();
        if (isNaN(dateObj.getTime())) {
            return res.status(400).json({ success: false, message: 'รูปแบบวันที่จ่ายไม่ถูกต้อง' });
        }

        if (source === 'refund') {
            const tx = await FinanceTransaction.findById(txId);
            if (!tx || !Array.isArray(tx.expensePayments)) {
                return res.status(404).json({ success: false, message: 'ไม่พบรายการที่ต้องการแก้ไข' });
            }
            let pIdx = tx.expensePayments.findIndex(p => p && p._id && String(p._id) === String(paymentId));
            if (pIdx === -1 && typeof paymentIndex === 'number') pIdx = paymentIndex;
            if (pIdx < 0 || !tx.expensePayments[pIdx]) {
                return res.status(404).json({ success: false, message: 'ไม่พบประวัติการจ่ายเงินที่ต้องการแก้ไข' });
            }

            const totalCost = Math.abs(Number(tx.netTotal || 0));
            const otherPaid = tx.expensePayments.reduce((s, p, idx) => idx === pIdx ? s : s + Number(p.amount || 0), 0);
            const maxAllowed = Math.max(0, totalCost - otherPaid);
            if (payAmt > maxAllowed + 0.01) {
                return res.status(400).json({ success: false, message: `จำนวนเงินที่แก้ไข (${payAmt.toLocaleString()} ฿) เกินยอดคงเหลือ (${maxAllowed.toLocaleString()} ฿)` });
            }

            tx.expensePayments[pIdx].amount = payAmt;
            tx.expensePayments[pIdx].paidDate = dateObj;
            tx.expensePayments[pIdx].note = String(note || '').trim();
            tx.markModified('expensePayments');
            await tx.save();
            return res.json({ success: true, message: 'แก้ไขข้อมูลการจ่ายเงินสำเร็จ' });
        }

        let claim = claimDocId ? await Claim.findById(claimDocId) : null;
        if (!claim && claimId && claimId !== '-') {
            claim = await Claim.findOne({ claimId: String(claimId) });
        }
        if (!claim) return res.status(404).json({ success: false, message: 'ไม่พบข้อมูลงานเคลม' });

        let targetUpdate = updateId && Array.isArray(claim.updates)
            ? claim.updates.find(u => u && u._id && String(u._id) === String(updateId))
            : null;
        if (!targetUpdate && typeof updateIndex === 'number' && Array.isArray(claim.updates)) {
            targetUpdate = claim.updates[updateIndex];
        }
        if (!targetUpdate || !Array.isArray(targetUpdate.payments)) {
            return res.status(404).json({ success: false, message: 'ไม่พบรายการค่าใช้จ่าย' });
        }

        let pIdx = targetUpdate.payments.findIndex(p => p && p._id && String(p._id) === String(paymentId));
        if (pIdx === -1 && typeof paymentIndex === 'number') pIdx = paymentIndex;
        if (pIdx < 0 || !targetUpdate.payments[pIdx]) {
            return res.status(404).json({ success: false, message: 'ไม่พบประวัติการจ่ายเงินที่ต้องการแก้ไข' });
        }

        const totalCost = Number(targetUpdate.cost || 0);
        const otherPaid = targetUpdate.payments.reduce((s, p, idx) => idx === pIdx ? s : s + Number(p.amount || 0), 0);
        const maxAllowed = Math.max(0, totalCost - otherPaid);
        if (payAmt > maxAllowed + 0.01) {
            return res.status(400).json({ success: false, message: `จำนวนเงินที่แก้ไข (${payAmt.toLocaleString()} ฿) เกินยอดคงเหลือ (${maxAllowed.toLocaleString()} ฿)` });
        }

        targetUpdate.payments[pIdx].amount = payAmt;
        targetUpdate.payments[pIdx].paidDate = dateObj;
        targetUpdate.payments[pIdx].note = String(note || '').trim();
        claim.markModified('updates');
        await claim.save();

        await logAction(
            'Edit Claim Expense Payment',
            `แก้ไขข้อมูลการจ่ายเงินเคลม ${claim.claimId || '-'} จำนวน ${payAmt.toLocaleString()} บาท (วันที่จ่าย: ${dateObj.toISOString().split('T')[0]})`,
            staffName || 'System'
        );

        return res.json({ success: true, message: 'แก้ไขข้อมูลการจ่ายเงินสำเร็จ' });
    } catch (err) {
        console.error('PUT /api/finance/expenses/pay error:', err);
        return res.status(500).json({ success: false, message: err.message });
    }
});

// ลบรายการจ่ายเงินของรายจ่ายเคลม
app.delete('/api/finance/expenses/pay', async (req, res) => {
    try {
        const { source, claimDocId, claimId, updateId, updateIndex, txId, paymentId, paymentIndex, staffName } = req.body || {};

        if (source === 'refund') {
            const tx = await FinanceTransaction.findById(txId);
            if (!tx || !Array.isArray(tx.expensePayments)) {
                return res.status(404).json({ success: false, message: 'ไม่พบรายการที่ต้องการลบ' });
            }
            let pIdx = tx.expensePayments.findIndex(p => p && p._id && String(p._id) === String(paymentId));
            if (pIdx === -1 && typeof paymentIndex === 'number') pIdx = paymentIndex;
            if (pIdx < 0 || !tx.expensePayments[pIdx]) {
                return res.status(404).json({ success: false, message: 'ไม่พบประวัติการจ่ายเงินที่ต้องการลบ' });
            }
            tx.expensePayments.splice(pIdx, 1);
            tx.markModified('expensePayments');
            await tx.save();
            return res.json({ success: true, message: 'ลบประวัติการจ่ายเงินเรียบร้อยแล้ว' });
        }

        let claim = claimDocId ? await Claim.findById(claimDocId) : null;
        if (!claim && claimId && claimId !== '-') {
            claim = await Claim.findOne({ claimId: String(claimId) });
        }
        if (!claim) return res.status(404).json({ success: false, message: 'ไม่พบข้อมูลงานเคลม' });

        let targetUpdate = updateId && Array.isArray(claim.updates)
            ? claim.updates.find(u => u && u._id && String(u._id) === String(updateId))
            : null;
        if (!targetUpdate && typeof updateIndex === 'number' && Array.isArray(claim.updates)) {
            targetUpdate = claim.updates[updateIndex];
        }
        if (!targetUpdate || !Array.isArray(targetUpdate.payments)) {
            return res.status(404).json({ success: false, message: 'ไม่พบรายการค่าใช้จ่าย' });
        }

        let pIdx = targetUpdate.payments.findIndex(p => p && p._id && String(p._id) === String(paymentId));
        if (pIdx === -1 && typeof paymentIndex === 'number') pIdx = paymentIndex;
        if (pIdx < 0 || !targetUpdate.payments[pIdx]) {
            return res.status(404).json({ success: false, message: 'ไม่พบประวัติการจ่ายเงินที่ต้องการลบ' });
        }

        const removed = targetUpdate.payments[pIdx];
        targetUpdate.payments.splice(pIdx, 1);
        claim.markModified('updates');
        await claim.save();

        await logAction(
            'Delete Claim Expense Payment',
            `ลบประวัติการจ่ายเงินเคลม ${claim.claimId || '-'} จำนวน ${Number(removed.amount || 0).toLocaleString()} บาท`,
            staffName || 'System'
        );

        return res.json({ success: true, message: 'ลบประวัติการจ่ายเงินเรียบร้อยแล้ว' });
    } catch (err) {
        console.error('DELETE /api/finance/expenses/pay error:', err);
        return res.status(500).json({ success: false, message: err.message });
    }
});

async function calculateTotalClaimExpense(query = {}) {
    const baseMatch = buildExpenseFilterMatch(query);

    const pipeline = [
        {
            $project: {
                claimId: 1,
                policyNumber: 1,
                customerName: 1,
                customerPhone: 1,
                deviceModel: 1,
                claimShopName: 1,
                claimDate: 1,
                totalCost: 1,
                status: 1,
                updates: 1
            }
        },
        {
            $facet: {
                updateAgg: [
                    { $unwind: { path: '$updates', preserveNullAndEmptyArrays: false } },
                    {
                        $addFields: {
                            __expenseDate: '$updates.date',
                            __expenseAmount: { $ifNull: ['$updates.cost', 0] },
                            __paidAmount: {
                                $reduce: {
                                    input: { $ifNull: ['$updates.payments', []] },
                                    initialValue: 0,
                                    in: { $add: ['$$value', { $ifNull: ['$$this.amount', 0] }] }
                                }
                            }
                        }
                    },
                    { $match: { __expenseAmount: { $gt: 0 } } },
                    { $match: { 'updates.title': { $ne: 'ลูกค้าตกลงรับเครื่องคืนและชำระเงินส่วนต่าง' } } },
                    { $match: { $or: [{ 'updates.title': { $not: /\(เกินวงเงิน\)/ } }, { status: { $ne: 'ลูกค้าสละสิทธิ์เครื่อง' } }] } },
                    ...(Object.keys(baseMatch).length > 0 ? [{ $match: baseMatch }] : []),
                    {
                        $group: {
                            _id: null,
                            totalRecorded: { $sum: '$__expenseAmount' },
                            totalRecordedCount: { $sum: 1 },
                            totalExpense: {
                                $sum: { $cond: [{ $gt: ['$__paidAmount', 0] }, '$__paidAmount', 0] }
                            },
                            count: {
                                $sum: { $cond: [{ $gt: ['$__paidAmount', 0] }, 1, 0] }
                            },
                            unpaidExpense: {
                                $sum: { $max: [0, { $subtract: ['$__expenseAmount', '$__paidAmount'] }] }
                            },
                            unpaidCount: {
                                $sum: { $cond: [{ $gt: [{ $subtract: ['$__expenseAmount', '$__paidAmount'] }, 0.009] }, 1, 0] }
                            }
                        }
                    }
                ]
            }
        },
        {
            $project: {
                totalRecorded: { $ifNull: [{ $arrayElemAt: ['$updateAgg.totalRecorded', 0] }, 0] },
                totalRecordedCount: { $ifNull: [{ $arrayElemAt: ['$updateAgg.totalRecordedCount', 0] }, 0] },
                totalExpense: { $ifNull: [{ $arrayElemAt: ['$updateAgg.totalExpense', 0] }, 0] },
                count: { $ifNull: [{ $arrayElemAt: ['$updateAgg.count', 0] }, 0] },
                unpaidExpense: { $ifNull: [{ $arrayElemAt: ['$updateAgg.unpaidExpense', 0] }, 0] },
                unpaidCount: { $ifNull: [{ $arrayElemAt: ['$updateAgg.unpaidCount', 0] }, 0] }
            }
        }
    ];

    const rows = await Claim.aggregate(pipeline);
    const r0 = (rows && rows[0]) || {};
    const claimRepairRecordedCost = Number(r0.totalRecorded || 0);
    const claimRepairRecordedCount = Number(r0.totalRecordedCount || 0);
    const claimRepairCost = Number(r0.totalExpense || 0);
    const claimRepairCount = Number(r0.count || 0);
    const claimRepairUnpaidCost = Number(r0.unpaidExpense || 0);
    const claimRepairUnpaidCount = Number(r0.unpaidCount || 0);

    // Add refund transaction amounts
    const refundTxQuery = { actionType: 'คืนเงินชดเชยสละสิทธิ์เครื่อง' };
    if (query.startDate) {
        refundTxQuery.transactionDate = { ...(refundTxQuery.transactionDate || {}), $gte: new Date(String(query.startDate)) };
    }
    if (query.endDate) {
        refundTxQuery.transactionDate = { ...(refundTxQuery.endDate || {}), $lte: new Date(String(query.endDate) + 'T23:59:59.999Z') };
    }
    if (query.search) {
        const regex = { $regex: String(query.search), $options: 'i' };
        refundTxQuery.$or = [
            { policyNumber: regex },
            { customerName: regex },
            { actionType: regex }
        ];
    }
    const refundRows = await FinanceTransaction.aggregate([
        { $match: refundTxQuery },
        {
            $addFields: {
                __totalAmt: { $abs: { $ifNull: ['$netTotal', 0] } },
                __paidAmount: {
                    $reduce: {
                        input: { $ifNull: ['$expensePayments', []] },
                        initialValue: 0,
                        in: { $add: ['$$value', { $ifNull: ['$$this.amount', 0] }] }
                    }
                }
            }
        },
        {
            $group: {
                _id: null,
                totalRecorded: { $sum: '$__totalAmt' },
                totalRecordedCount: { $sum: 1 },
                totalRefund: { $sum: { $cond: [{ $gt: ['$__paidAmount', 0] }, '$__paidAmount', 0] } },
                count: { $sum: { $cond: [{ $gt: ['$__paidAmount', 0] }, 1, 0] } },
                unpaidRefund: { $sum: { $max: [0, { $subtract: ['$__totalAmt', '$__paidAmount'] }] } },
                unpaidCount: { $sum: { $cond: [{ $gt: [{ $subtract: ['$__totalAmt', '$__paidAmount'] }, 0.009] }, 1, 0] } }
            }
        }
    ]);
    const rf0 = (refundRows && refundRows[0]) || {};
    const claimRefundRecordedCost = Number(rf0.totalRecorded || 0);
    const claimRefundRecordedCount = Number(rf0.totalRecordedCount || 0);
    const claimRefundCost = Math.abs(Number(rf0.totalRefund || 0));
    const claimRefundCount = Number(rf0.count || 0);
    const claimRefundUnpaidCost = Number(rf0.unpaidRefund || 0);
    const claimRefundUnpaidCount = Number(rf0.unpaidCount || 0);

    // Add manual expense amounts
    const manualSumQuery = {};
    if (query.startDate) {
        manualSumQuery.expenseDate = { ...(manualSumQuery.expenseDate || {}), $gte: new Date(String(query.startDate)) };
    }
    if (query.endDate) {
        manualSumQuery.expenseDate = { ...(manualSumQuery.expenseDate || {}), $lte: new Date(String(query.endDate) + 'T23:59:59.999Z') };
    }
    if (query.search) {
        const regex = { $regex: String(query.search), $options: 'i' };
        manualSumQuery.$or = [
            { title: regex },
            { category: regex },
            { note: regex },
            { recordedBy: regex }
        ];
    }
    const manualSumRows = await ManualExpense.aggregate([
        { $match: manualSumQuery },
        { $group: { _id: null, totalManual: { $sum: '$amount' }, count: { $sum: 1 } } }
    ]);
    let manualExpenseCost = 0;
    let manualExpenseCount = 0;
    if (manualSumRows && manualSumRows.length > 0) {
        manualExpenseCost = Number(manualSumRows[0].totalManual || 0);
        manualExpenseCount = Number(manualSumRows[0].count || 0);
    }

    const totalClaimPaidCost = claimRepairCost + claimRefundCost;
    const totalClaimPaidCount = claimRepairCount + claimRefundCount;
    const totalClaimRecordedCost = claimRepairRecordedCost + claimRefundRecordedCost;
    const totalClaimRecordedCount = claimRepairRecordedCount + claimRefundRecordedCount;
    const totalClaimUnpaidCost = claimRepairUnpaidCost + claimRefundUnpaidCost;
    const totalClaimUnpaidCount = claimRepairUnpaidCount + claimRefundUnpaidCount;
    const totalClaimExpense = totalClaimPaidCost + manualExpenseCost;
    const totalClaimCount = totalClaimPaidCount + manualExpenseCount;

    return {
        claimRepairCost,
        claimRepairCount,
        claimRepairRecordedCost,
        claimRepairRecordedCount,
        claimRepairUnpaidCost,
        claimRepairUnpaidCount,
        claimRefundCost,
        claimRefundCount,
        claimRefundRecordedCost,
        claimRefundRecordedCount,
        claimRefundUnpaidCost,
        claimRefundUnpaidCount,
        manualExpenseCost,
        manualExpenseCount,
        totalClaimPaidCost,
        totalClaimPaidCount,
        totalClaimRecordedCost,
        totalClaimRecordedCount,
        totalClaimUnpaidCost,
        totalClaimUnpaidCount,
        totalClaimExpense,
        totalClaimCount
    };
}

app.get('/api/finance/expenses/summary', async (req, res) => {
    try {
        const result = await calculateTotalClaimExpense(req.query);
        res.json({ totalExpense: result.totalClaimExpense, breakdown: result });
    } catch (err) {
        res.status(500).json({ message: err.message });
    }
});

app.get('/api/finance/expenses/export/excel', async (req, res) => {
    try {
        const { startDate, endDate } = req.query || {};
        const baseMatch = buildExpenseFilterMatch(req.query);

        const pipeline = [
            {
                $project: {
                    claimId: 1,
                    policyNumber: 1,
                    customerName: 1,
                    customerPhone: 1,
                    deviceModel: 1,
                    claimShopName: 1,
                    claimDate: 1,
                    totalCost: 1,
                    status: 1,
                    staffName: 1,
                    updates: 1
                }
            },
            {
                $facet: {
                    updateExpenses: [
                        { $unwind: { path: '$updates', preserveNullAndEmptyArrays: false } },
                        {
                            $addFields: {
                                __expenseDate: '$updates.date',
                                __expenseAmount: { $ifNull: ['$updates.cost', 0] },
                                __paidAmount: {
                                    $reduce: {
                                        input: { $ifNull: ['$updates.payments', []] },
                                        initialValue: 0,
                                        in: { $add: ['$$value', { $ifNull: ['$$this.amount', 0] }] }
                                    }
                                }
                            }
                        },
                        { $match: { __expenseAmount: { $gt: 0 }, __paidAmount: { $gt: 0 } } },
                        { $match: { 'updates.title': { $ne: 'ลูกค้าตกลงรับเครื่องคืนและชำระเงินส่วนต่าง' } } },
                        { $match: { $or: [{ 'updates.title': { $not: /\(เกินวงเงิน\)/ } }, { status: { $ne: 'ลูกค้าสละสิทธิ์เครื่อง' } }] } },
                        ...(Object.keys(baseMatch).length > 0 ? [{ $match: baseMatch }] : []),
                        {
                            $project: {
                                _id: 0,
                                expenseDate: '$__expenseDate',
                                claimId: 1,
                                policyNumber: 1,
                                customerName: 1,
                                deviceModel: 1,
                                claimShopName: 1,
                                expenseTitle: { $ifNull: ['$updates.title', 'ค่าใช้จ่าย'] },
                                costItems: { $ifNull: ['$updates.costItems', []] },
                                amount: '$__paidAmount',
                                centerName: { $ifNull: ['$updates.centerName', ''] },
                                recordedBy: {
                                    $cond: {
                                        if: { $gt: [{ $strLenCP: { $ifNull: ['$updates.recordedBy', ''] } }, 0] },
                                        then: '$updates.recordedBy',
                                        else: {
                                            $cond: {
                                                if: { $gt: [{ $strLenCP: { $ifNull: ['$staffName', ''] } }, 0] },
                                                then: '$staffName',
                                                else: '-'
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    ]
                }
            },
            {
                $project: {
                    expenses: { $concatArrays: ['$updateExpenses'] }
                }
            },
            { $unwind: { path: '$expenses', preserveNullAndEmptyArrays: false } },
            { $replaceRoot: { newRoot: '$expenses' } },
            { $sort: { expenseDate: -1 } }
        ];

        let rows = await Claim.aggregate(pipeline);
        rows = (Array.isArray(rows) ? rows : []).map(r => {
            if (Array.isArray(r.costItems) && r.costItems.length > 0) {
                const breakdown = r.costItems.map(ci => `${ci.label || 'ค่าใช้จ่าย'}: ${Number(ci.amount || 0).toLocaleString()}฿`).join(', ');
                r.expenseTitle = `${r.expenseTitle || 'ค่าใช้จ่าย'} (${breakdown})`;
            }
            return r;
        });

        // Fetch refund transactions and map to export schema
        const refundTxQuery = { actionType: 'คืนเงินชดเชยสละสิทธิ์เครื่อง' };
        if (startDate) {
            refundTxQuery.transactionDate = { ...(refundTxQuery.transactionDate || {}), $gte: new Date(String(startDate)) };
        }
        if (endDate) {
            refundTxQuery.transactionDate = { ...(refundTxQuery.transactionDate || {}), $lte: new Date(String(endDate) + 'T23:59:59.999Z') };
        }
        if (req.query && req.query.search) {
            const regex = { $regex: String(req.query.search), $options: 'i' };
            refundTxQuery.$or = [
                { policyNumber: regex },
                { customerName: regex },
                { actionType: regex },
                { recordedBy: regex }
            ];
        }
        const refundRows = await FinanceTransaction.find(refundTxQuery).lean();
        const formattedRefunds = refundRows.map(tx => {
            const paidAmt = (Array.isArray(tx.expensePayments) ? tx.expensePayments : []).reduce((s, p) => s + Number((p && p.amount) || 0), 0);
            if (paidAmt <= 0) return null;
            return {
                expenseDate: tx.transactionDate,
                claimId: '-',
                policyNumber: tx.policyNumber || '-',
                customerName: tx.customerName || '-',
                customerPhone: '-',
                deviceModel: '-',
                claimShopName: '-',
                expenseTitle: tx.actionType,
                amount: paidAmt,
                centerName: '-',
                recordedBy: tx.recordedBy || '-'
            };
        }).filter(Boolean);

        rows = [...rows, ...formattedRefunds];

        // Fetch manual expenses for export
        const manualExportQuery = {};
        if (startDate) {
            manualExportQuery.expenseDate = { ...(manualExportQuery.expenseDate || {}), $gte: new Date(String(startDate)) };
        }
        if (endDate) {
            manualExportQuery.expenseDate = { ...(manualExportQuery.expenseDate || {}), $lte: new Date(String(endDate) + 'T23:59:59.999Z') };
        }
        const manualExportRows = await ManualExpense.find(manualExportQuery).lean();
        const formattedManualExport = manualExportRows.map(m => ({
            expenseDate: m.expenseDate,
            claimId: '-',
            policyNumber: '-',
            customerName: '-',
            deviceModel: '-',
            claimShopName: '-',
            expenseTitle: m.title,
            centerName: m.category,
            amount: m.amount,
            source: 'manual',
            note: m.note || '',
            recordedBy: m.recordedBy || '-'
        }));

        rows = [...rows, ...formattedManualExport].sort((a, b) => new Date(b.expenseDate) - new Date(a.expenseDate));

        const workbook = new ExcelJS.Workbook();
        workbook.creator = 'EasyCare';
        workbook.created = new Date();

        const ws = workbook.addWorksheet('Claim Expenses');
        ws.columns = [
            { header: 'วันที่ทำรายการ', key: 'expenseDate', width: 22 },
            { header: 'เลขที่เคลม', key: 'claimId', width: 14 },
            { header: 'เลขกรมธรรม์', key: 'policyNumber', width: 16 },
            { header: 'ลูกค้า', key: 'customerName', width: 22 },
            { header: 'สินค้า', key: 'deviceModel', width: 18 },
            { header: 'ร้านค้า', key: 'claimShopName', width: 18 },
            { header: 'รายการ', key: 'expenseTitle', width: 20 },
            { header: 'หมวดหมู่/สถานที่', key: 'centerName', width: 18 },
            { header: 'จำนวนเงิน', key: 'amount', width: 14 },
            { header: 'ที่มา', key: 'source', width: 14 },
            { header: 'หมายเหตุ', key: 'note', width: 24 },
            { header: 'ผู้บันทึก', key: 'recordedBy', width: 18 }
        ];
        ws.getRow(1).font = { bold: true };

        for (const r of (Array.isArray(rows) ? rows : [])) {
            ws.addRow({
                expenseDate: r && r.expenseDate ? new Date(r.expenseDate) : null,
                claimId: (r && r.claimId) || '',
                policyNumber: (r && r.policyNumber) || '',
                customerName: (r && r.customerName) || '',
                deviceModel: (r && r.deviceModel) || '',
                claimShopName: (r && r.claimShopName) || '',
                expenseTitle: (r && r.expenseTitle) || '',
                centerName: (r && r.centerName) || '',
                amount: Number((r && r.amount) || 0),
                source: (r && r.source === 'manual') ? 'บันทึกเอง' : 'เคลม',
                note: (r && r.note) || '',
                recordedBy: (r && r.recordedBy) || ''
            });
        }

        ws.getColumn('expenseDate').numFmt = 'dd/mm/yyyy hh:mm';
        ws.getColumn('amount').numFmt = '#,##0.00';

        const safeStart = startDate ? String(startDate) : '';
        const safeEnd = endDate ? String(endDate) : '';
        const fileName = `claim_expenses_${safeStart || 'all'}_${safeEnd || 'all'}.xlsx`;

        res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
        res.setHeader('Content-Disposition', `attachment; filename="${fileName}"`);
        await workbook.xlsx.write(res);
        res.end();
    } catch (err) {
        res.status(500).json({ message: err.message });
    }
});

// ==========================================
// EXCEL EXPORT APIs
// ==========================================

// 1. Export Warranties
app.get('/api/warranties/export/excel', checkAdminRole, async (req, res) => {
    try {
        let match = buildWarrantyFilterMatch(req.query);
        match = applyDashStatusFilter(match, req.query.status);
        const rows = await Warranty.find(match).sort({ createdAt: -1 }).lean();

        const workbook = new ExcelJS.Workbook();
        const ws = workbook.addWorksheet('Warranties');

        ws.columns = [
            { header: 'รหัสระบบ (_id)', key: '_id', width: 25 },
            { header: 'วันที่สร้าง (CreatedAt)', key: 'createdAt', width: 22 },
            { header: 'เลขกรมธรรม์', key: 'policyNumber', width: 22 },
            { header: 'รหัสสมาชิก', key: 'memberId', width: 15 },
            { header: 'ร้านค้า', key: 'shopName', width: 20 },
            { header: 'ประเภทการคุ้มครอง', key: 'protectionType', width: 20 },
            { header: 'พนักงานขาย', key: 'staffName', width: 20 },
            { header: 'ราคาเครื่อง (ที่กรอก)', key: 'devicePrice', width: 15 },
            { header: 'จ่ายแล้ว (งวด)', key: 'installmentsPaid', width: 15 },
            { header: 'ยอดเคลมใช้ไป', key: 'usedCoverage', width: 15 },
            { header: 'ชื่อลูกค้า', key: 'customerName', width: 25 },
            { header: 'เบอร์โทร', key: 'phone', width: 15 },
            { header: 'วันเกิด', key: 'dob', width: 15 },
            { header: 'อายุ', key: 'age', width: 10 },
            { header: 'ที่อยู่', key: 'address', width: 40 },
            { header: 'อุปกรณ์ (ประเภท)', key: 'deviceType', width: 15 },
            { header: 'รุ่นสินค้า', key: 'deviceModel', width: 20 },
            { header: 'สี', key: 'deviceColor', width: 15 },
            { header: 'ความจุ', key: 'deviceCapacity', width: 15 },
            { header: 'Serial', key: 'serial', width: 20 },
            { header: 'IMEI', key: 'imei', width: 20 },
            { header: 'มูลค่าเครื่อง (อ้างอิง)', key: 'deviceValue', width: 15 },
            { header: 'สิ้นสุดประกันศูนย์', key: 'officialWarrantyEnd', width: 15 },
            { header: 'แพ็กเกจ', key: 'packagePlan', width: 20 },
            { header: 'ราคาแพ็กเกจ', key: 'packagePrice', width: 15 },
            { header: 'วันเริ่มคุ้มครอง', key: 'warrantyStart', width: 22 },
            { header: 'วันสิ้นสุดคุ้มครอง', key: 'warrantyEnd', width: 22 },
            { header: 'วิธีชำระเงิน', key: 'paymentMethod', width: 15 },
            { header: 'สถานะชำระเงิน', key: 'paymentStatus', width: 15 },
            { header: 'วันที่ชำระเงิน', key: 'paidDate', width: 22 },
            { header: 'ยอดเงินสด', key: 'paidCash', width: 15 },
            { header: 'ยอดโอน', key: 'paidTransfer', width: 15 },
            { header: 'เลขอ้างอิงชำระเงิน', key: 'refId', width: 20 },
            { header: 'ตารางผ่อนชำระ', key: 'paymentSchedule', width: 40 },
            { header: 'สถานะการอนุมัติ', key: 'approvalStatus', width: 15 },
            { header: 'ผู้อนุมัติ', key: 'approver', width: 20 },
            { header: 'วันที่อนุมัติ', key: 'approvalDate', width: 22 },
            { header: 'สถานะการเคลม', key: 'claimStatus', width: 15 },
            { header: 'ผู้ปฏิเสธ', key: 'rejectBy', width: 20 },
            { header: 'วันที่ปฏิเสธ', key: 'rejectDate', width: 22 },
            { header: 'เหตุผลปฏิเสธ', key: 'rejectReason', width: 30 },
            { header: 'วันที่แก้ไข (UpdatedAt)', key: 'updatedAt', width: 22 }
        ];
        ws.getRow(1).font = { bold: true };

        for (const r of rows) {
            ws.addRow({
                _id: String(r._id || ''),
                createdAt: r.createdAt ? new Date(r.createdAt) : null,
                policyNumber: r.policyNumber || '-',
                memberId: r.memberId || '-',
                shopName: r.shopName || '-',
                protectionType: r.protectionType || '-',
                staffName: r.staffName || '-',
                devicePrice: Number(r.devicePrice || 0),
                installmentsPaid: r.installmentsPaid || 0,
                usedCoverage: Number(r.usedCoverage || 0),
                customerName: `${r.customer?.firstName || ''} ${r.customer?.lastName || ''}`.trim() || '-',
                phone: r.customer?.phone || '-',
                dob: r.customer?.dob ? new Date(r.customer.dob) : null,
                age: r.customer?.age || '-',
                address: r.customer?.address || '-',
                deviceType: r.device?.type || '-',
                deviceModel: r.device?.model || '-',
                deviceColor: r.device?.color || '-',
                deviceCapacity: r.device?.capacity || '-',
                serial: r.device?.serial || '-',
                imei: r.device?.imei || '-',
                deviceValue: Number(r.device?.deviceValue || 0),
                officialWarrantyEnd: r.device?.officialWarrantyEnd ? new Date(r.device.officialWarrantyEnd) : null,
                packagePlan: r.package?.plan || '-',
                packagePrice: Number(r.package?.price || 0),
                warrantyStart: r.warrantyDates?.start ? new Date(r.warrantyDates.start) : null,
                warrantyEnd: r.warrantyDates?.end ? new Date(r.warrantyDates.end) : null,
                paymentMethod: r.payment?.method || '-',
                paymentStatus: r.payment?.status || '-',
                paidDate: r.payment?.paidDate ? new Date(r.payment.paidDate) : null,
                paidCash: Number(r.payment?.paidCash || 0),
                paidTransfer: Number(r.payment?.paidTransfer || 0),
                refId: r.payment?.refId || '-',
                paymentSchedule: r.payment?.schedule ? JSON.stringify(r.payment.schedule) : '-',
                approvalStatus: r.approvalStatus || '-',
                approver: r.approver || '-',
                approvalDate: r.approvalDate ? new Date(r.approvalDate) : null,
                claimStatus: r.claimStatus || '-',
                rejectBy: r.rejectBy || '-',
                rejectDate: r.rejectDate ? new Date(r.rejectDate) : null,
                rejectReason: r.rejectReason || '-',
                updatedAt: r.updatedAt ? new Date(r.updatedAt) : null
            });
        }

        ['createdAt', 'warrantyStart', 'warrantyEnd', 'paidDate', 'approvalDate', 'rejectDate', 'updatedAt'].forEach(col => {
            if (ws.getColumn(col)) ws.getColumn(col).numFmt = 'dd/mm/yyyy hh:mm';
        });
        ['dob', 'officialWarrantyEnd'].forEach(col => {
            if (ws.getColumn(col)) ws.getColumn(col).numFmt = 'dd/mm/yyyy';
        });
        ['devicePrice', 'usedCoverage', 'deviceValue', 'packagePrice', 'paidCash', 'paidTransfer'].forEach(col => {
            if (ws.getColumn(col)) ws.getColumn(col).numFmt = '#,##0.00';
        });

        res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
        res.setHeader('Content-Disposition', 'attachment; filename="Warranties.xlsx"');
        await workbook.xlsx.write(res);
        res.end();
    } catch (err) {
        console.error('Export Warranties Error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// 2. Export Claims
app.get('/api/claims/export/excel', checkAdminRole, async (req, res) => {
    try {
        const match = buildClaimFilterMatch(req.query);
        const rows = await Claim.find(match).sort({ claimDate: -1 }).lean();

        const workbook = new ExcelJS.Workbook();
        const ws = workbook.addWorksheet('Claims');

        ws.columns = [
            { header: 'รหัสระบบ (_id)', key: '_id', width: 25 },
            { header: 'วันที่สร้าง (CreatedAt)', key: 'createdAt', width: 22 },
            { header: 'เลขที่เคลม', key: 'claimId', width: 15 },
            { header: 'รหัสกรมธรรม์เอกสาร (warrantyId)', key: 'warrantyId', width: 25 },
            { header: 'เลขกรมธรรม์', key: 'policyNumber', width: 22 },
            { header: 'รหัสสมาชิก', key: 'memberId', width: 15 },
            { header: 'ร้านที่เคลม', key: 'claimShopName', width: 20 },
            { header: 'ชื่อลูกค้า', key: 'customerName', width: 25 },
            { header: 'เบอร์โทรศัพท์ลูกค้า', key: 'customerPhone', width: 15 },
            { header: 'รุ่นอุปกรณ์', key: 'deviceModel', width: 20 },
            { header: 'สถานะเปิด/ปิดเครื่อง', key: 'devicePowerState', width: 15 },
            { header: 'IMEI', key: 'imei', width: 20 },
            { header: 'Serial Number', key: 'serialNumber', width: 20 },
            { header: 'สี', key: 'color', width: 15 },
            { header: 'วันที่แจ้งเคลม', key: 'claimDate', width: 22 },
            { header: 'อาการเสีย', key: 'symptoms', width: 40 },
            { header: 'รูปภาพอาการเสีย', key: 'images', width: 30 },
            { header: 'เจ้าหน้าที่', key: 'staffName', width: 20 },
            { header: 'วิธีรับเครื่องคืน', key: 'returnMethod', width: 15 },
            { header: 'สาขาที่รับคืน', key: 'pickupBranch', width: 20 },
            { header: 'ประเภทที่อยู่จัดส่ง', key: 'deliveryAddressType', width: 20 },
            { header: 'รายละเอียดที่อยู่จัดส่ง', key: 'deliveryAddressDetail', width: 40 },
            { header: 'สถานะงานซ่อม', key: 'status', width: 20 },
            { header: 'ค่าใช้จ่ายรวม', key: 'totalCost', width: 15 },
            { header: 'ค่าส่วนต่าง', key: 'excessCost', width: 15 },
            { header: 'ยอดคืนเงิน', key: 'refundAmount', width: 15 },
            { header: 'การตัดสินใจของลูกค้า', key: 'customerDecision', width: 20 },
            { header: 'วิธีรับเครื่องคืน (ส่งมอบจริง)', key: 'completedReturnMethod', width: 20 },
            { header: 'สาขาที่รับคืน (ส่งมอบจริง)', key: 'completedReturnBranch', width: 20 },
            { header: 'ประเภทที่อยู่จัดส่ง (ส่งมอบจริง)', key: 'completedDeliveryAddressType', width: 20 },
            { header: 'รายละเอียดที่อยู่จัดส่ง (ส่งมอบจริง)', key: 'completedDeliveryAddressDetail', width: 40 },
            { header: 'วันที่ลูกค้ามารับ/จัดส่ง', key: 'pickupDate', width: 22 },
            { header: 'ประวัติอัปเดต (JSON)', key: 'updates', width: 40 },
            { header: 'สภาพเครื่องตรวจสอบ (JSON)', key: 'deviceCondition', width: 40 },
            { header: 'วันที่แก้ไข (UpdatedAt)', key: 'updatedAt', width: 22 }
        ];
        ws.getRow(1).font = { bold: true };

        for (const r of rows) {
            ws.addRow({
                _id: String(r._id || ''),
                createdAt: r.createdAt ? new Date(r.createdAt) : null,
                claimId: r.claimId || '-',
                warrantyId: String(r.warrantyId || '-'),
                policyNumber: r.policyNumber || '-',
                memberId: r.memberId || '-',
                claimShopName: r.claimShopName || '-',
                customerName: r.customerName || '-',
                customerPhone: r.customerPhone || '-',
                deviceModel: r.deviceModel || '-',
                devicePowerState: r.devicePowerState || '-',
                imei: r.imei || '-',
                serialNumber: r.serialNumber || '-',
                color: r.color || '-',
                claimDate: r.claimDate ? new Date(r.claimDate) : null,
                symptoms: r.symptoms || '-',
                images: r.images ? r.images.join(', ') : '-',
                staffName: r.staffName || '-',
                returnMethod: r.returnMethod || '-',
                pickupBranch: r.pickupBranch || '-',
                deliveryAddressType: r.deliveryAddressType || '-',
                deliveryAddressDetail: r.deliveryAddressDetail || '-',
                status: r.status || '-',
                totalCost: Number(r.totalCost || 0),
                excessCost: Number(r.excessCost || 0),
                refundAmount: Number(r.refundAmount || 0),
                customerDecision: r.customerDecision || '-',
                completedReturnMethod: r.completedReturnMethod || '-',
                completedReturnBranch: r.completedReturnBranch || '-',
                completedDeliveryAddressType: r.completedDeliveryAddressType || '-',
                completedDeliveryAddressDetail: r.completedDeliveryAddressDetail || '-',
                pickupDate: r.pickupDate ? new Date(r.pickupDate) : null,
                updates: r.updates ? JSON.stringify(r.updates) : '-',
                deviceCondition: r.deviceCondition ? JSON.stringify(r.deviceCondition) : '-',
                updatedAt: r.updatedAt ? new Date(r.updatedAt) : null
            });
        }

        ['createdAt', 'claimDate', 'pickupDate', 'updatedAt'].forEach(col => {
            if (ws.getColumn(col)) ws.getColumn(col).numFmt = 'dd/mm/yyyy hh:mm';
        });
        ['totalCost', 'excessCost', 'refundAmount'].forEach(col => {
            if (ws.getColumn(col)) ws.getColumn(col).numFmt = '#,##0.00';
        });

        res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
        res.setHeader('Content-Disposition', 'attachment; filename="Claims.xlsx"');
        await workbook.xlsx.write(res);
        res.end();
    } catch (err) {
        console.error('Export Claims Error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// 3. Export Members
app.get('/api/members/export/excel', checkAdminRole, async (req, res) => {
    try {
        const { search, startDate, endDate } = req.query;
        let match = {};
        if (search) {
            const regex = { $regex: search, $options: 'i' };
            match.$or = [
                { memberId: regex },
                { citizenId: regex },
                { firstName: regex },
                { lastName: regex },
                { phone: regex },
                { createdBy: regex }
            ];
        }

        if (startDate || endDate) {
            match.createdAt = {};
            if (startDate) {
                match.createdAt.$gte = new Date(startDate);
            }
            if (endDate) {
                const end = new Date(endDate);
                end.setHours(23, 59, 59, 999);
                match.createdAt.$lte = end;
            }
        }

        const rows = await Member.find(match).sort({ createdAt: -1 }).lean();

        const workbook = new ExcelJS.Workbook();
        const ws = workbook.addWorksheet('Members');

        ws.columns = [
            { header: 'รหัสระบบ (_id)', key: '_id', width: 25 },
            { header: 'วันที่สร้าง (CreatedAt)', key: 'createdAt', width: 22 },
            { header: 'รหัสสมาชิก', key: 'memberId', width: 15 },
            { header: 'เลขบัตรประชาชน', key: 'citizenId', width: 20 },
            { header: 'คำนำหน้า', key: 'prefix', width: 10 },
            { header: 'ชื่อ (ไทย)', key: 'firstName', width: 20 },
            { header: 'นามสกุล (ไทย)', key: 'lastName', width: 20 },
            { header: 'ชื่อ (Eng)', key: 'firstNameEn', width: 20 },
            { header: 'นามสกุล (Eng)', key: 'lastNameEn', width: 20 },
            { header: 'เบอร์โทรศัพท์', key: 'phone', width: 15 },
            { header: 'วันเกิด', key: 'birthdate', width: 15 },
            { header: 'เพศ', key: 'gender', width: 10 },
            { header: 'ที่อยู่ปัจจุบัน', key: 'address', width: 40 },
            { header: 'ที่อยู่ตามบัตร ปชช', key: 'idCardAddress', width: 40 },
            { header: 'ที่อยู่จัดส่ง', key: 'shippingAddress', width: 40 },
            { header: 'รหัสไปรษณีย์', key: 'postalCode', width: 10 },
            { header: 'วันออกบัตร ปชช', key: 'issueDate', width: 15 },
            { header: 'วันหมดอายุบัตร ปชช', key: 'expiryDate', width: 15 },
            { header: 'บัญชี Facebook', key: 'facebook', width: 20 },
            { header: 'ลิงก์ Facebook', key: 'facebookLink', width: 30 },
            { header: 'ช่องทางรูปภาพ (Base64)', key: 'photo', width: 15 },
            { header: 'รู้จัก Easy.Care จากไหน', key: 'knowFrom', width: 22 },
            { header: 'ระบุเพิ่มเติม (ถ้ามี)', key: 'knowFromOther', width: 25 },
            { header: 'พนักงานที่เพิ่ม', key: 'createdBy', width: 20 },
            { header: 'วันที่แก้ไข (UpdatedAt)', key: 'updatedAt', width: 22 }
        ];
        ws.getRow(1).font = { bold: true };

        for (const r of rows) {
            ws.addRow({
                _id: String(r._id || ''),
                createdAt: r.createdAt ? new Date(r.createdAt) : null,
                memberId: r.memberId || '-',
                citizenId: r.citizenId || '-',
                prefix: r.prefix || '-',
                firstName: r.firstName || '-',
                lastName: r.lastName || '-',
                firstNameEn: r.firstNameEn || '-',
                lastNameEn: r.lastNameEn || '-',
                phone: r.phone || '-',
                birthdate: r.birthdate ? new Date(r.birthdate) : null,
                gender: r.gender || '-',
                address: r.address || '-',
                idCardAddress: r.idCardAddress || '-',
                shippingAddress: r.shippingAddress || '-',
                postalCode: r.postalCode || '-',
                issueDate: r.issueDate ? new Date(r.issueDate) : null,
                expiryDate: r.expiryDate ? new Date(r.expiryDate) : null,
                facebook: r.facebook || '-',
                facebookLink: r.facebookLink || '-',
                photo: r.photo ? 'มีข้อมูลรูปภาพ' : 'ไม่มี',
                knowFrom: r.knowFrom || '-',
                knowFromOther: r.knowFromOther || '-',
                createdBy: r.createdBy || '-',
                updatedAt: r.updatedAt ? new Date(r.updatedAt) : null
            });
        }

        ['createdAt', 'updatedAt'].forEach(col => {
            if (ws.getColumn(col)) ws.getColumn(col).numFmt = 'dd/mm/yyyy hh:mm';
        });
        ['birthdate', 'issueDate', 'expiryDate'].forEach(col => {
            if (ws.getColumn(col)) ws.getColumn(col).numFmt = 'dd/mm/yyyy';
        });

        res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
        res.setHeader('Content-Disposition', 'attachment; filename="Members.xlsx"');
        await workbook.xlsx.write(res);
        res.end();
    } catch (err) {
        console.error('Export Members Error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// ═══════════════════════════════════════════════════════════════════
// THAI ID CARD OCR — สแกนบัตรประชาชน (iApp Technology API v3)
// ═══════════════════════════════════════════════════════════════════
// ใช้ multer memoryStorage เพื่อเก็บไฟล์ใน RAM (ไม่ต้องอัพขึ้น Cloudinary)
// แล้วส่งต่อไปยัง iApp OCR API โดยตรง

const scanUpload = multer({ storage: multer.memoryStorage() });

app.post('/api/members/scan-id', scanUpload.single('file'), async (req, res) => {
    try {
        // ตรวจสอบว่ามีไฟล์ส่งมาหรือไม่
        if (!req.file) {
            return res.status(400).json({
                success: false,
                message: 'กรุณาอัพโหลดรูปภาพบัตรประชาชน'
            });
        }

        // ตรวจสอบว่ามี API Key หรือไม่
        const apiKey = process.env.IAPP_API_KEY;
        if (!apiKey) {
            return res.status(500).json({
                success: false,
                message: 'ยังไม่ได้ตั้งค่า IAPP_API_KEY ใน .env'
            });
        }

        console.log('Scan ID Card: uploading to iApp OCR API...');

        // ═══════════════════════════════════════════════════════
        // เรียก iApp Technology Thai National ID Card OCR API v3
        // ═══════════════════════════════════════════════════════
        const https = require('https');
        const boundary = '----FormBoundary' + Date.now().toString(16);

        // สร้าง multipart/form-data body ด้วย Buffer
        const fileField = Buffer.concat([
            Buffer.from(
                `--${boundary}\r\n` +
                `Content-Disposition: form-data; name="file"; filename="${req.file.originalname}"\r\n` +
                `Content-Type: ${req.file.mimetype}\r\n\r\n`
            ),
            req.file.buffer,
            Buffer.from(`\r\n--${boundary}--\r\n`)
        ]);

        const iAppResponse = await new Promise((resolve, reject) => {
            const options = {
                hostname: 'api.iapp.co.th',
                path: '/v3/store/ekyc/thai-national-id-card/front',
                method: 'POST',
                headers: {
                    'apikey': apiKey,
                    'Content-Type': `multipart/form-data; boundary=${boundary}`,
                    'Content-Length': fileField.length
                }
            };

            const request = https.request(options, (response) => {
                let data = '';
                response.on('data', chunk => { data += chunk; });
                response.on('end', () => {
                    try {
                        resolve({ statusCode: response.statusCode, data: JSON.parse(data) });
                    } catch (e) {
                        reject(new Error('ไม่สามารถอ่าน response จาก iApp API: ' + data.substring(0, 200)));
                    }
                });
            });

            request.on('error', reject);
            request.write(fileField);
            request.end();
        });

        console.log('iApp OCR Response status:', iAppResponse.statusCode);

        // ตรวจสอบ response
        const ocrResult = iAppResponse.data;
        if (iAppResponse.statusCode !== 200 || !ocrResult) {
            return res.status(400).json({
                success: false,
                message: 'iApp OCR API ตอบกลับผิดพลาด: ' + (ocrResult?.message || 'Unknown error')
            });
        }

        // ═══════════════════════════════════════════════════════
        // แปลงข้อมูลจาก iApp API → format ที่ Frontend ต้องการ
        // ═══════════════════════════════════════════════════════
        // DEBUG: แสดง raw response จาก iApp เพื่อตรวจสอบ field names
        console.log('===== RAW iApp OCR Response =====');
        console.log(JSON.stringify(ocrResult, null, 2));
        console.log('=================================');

        const raw = ocrResult;

        // ═══════════════════════════════════════════════════════
        // iApp API v3 actual field names:
        // th_init     = คำนำหน้า (เช่น "นาย")
        // th_fname    = ชื่อ (ไทย)
        // th_lname    = นามสกุล (ไทย)
        // en_fname    = ชื่อ (อังกฤษ)
        // en_lname    = นามสกุล (อังกฤษ)
        // th_dob      = วันเกิด (เช่น "24 มี.ค. 2546")
        // th_expire   = วันหมดอายุบัตร
        // th_issue    = วันออกบัตร
        // id_number   = เลขบัตรประชาชน
        // gender      = "Male" / "Female"
        // home_address, house_no, road, sub_district, district, province, postal_code = ที่อยู่
        // ═══════════════════════════════════════════════════════

        const prefix = (raw.th_init || '').trim();
        const firstName = (raw.th_fname || '').trim();
        const lastName = (raw.th_lname || '').trim();
        const firstNameEn = (raw.en_fname || '').trim();
        const lastNameEn = (raw.en_lname || '').trim();

        // แปลงเพศ Male/Female → ชาย/หญิง
        let gender = '';
        const rawGender = (raw.gender || '').trim().toLowerCase();
        if (rawGender === 'male') gender = 'ชาย';
        else if (rawGender === 'female') gender = 'หญิง';

        // แปลงวันที่ภาษาไทย (เช่น "24 มี.ค. 2546") → ISO format (YYYY-MM-DD)
        function parseThaiDate(dateStr) {
            if (!dateStr) return '';
            const str = dateStr.trim();

            // ถ้าเป็น ISO format อยู่แล้ว
            if (/^\d{4}-\d{2}-\d{2}$/.test(str)) return str;

            // ถ้าเป็น dd/mm/yyyy
            const slashMatch = str.match(/(\d{1,2})\/(\d{1,2})\/(\d{4})/);
            if (slashMatch) {
                let year = parseInt(slashMatch[3]);
                if (year > 2400) year -= 543;
                return `${year}-${slashMatch[2].padStart(2, '0')}-${slashMatch[1].padStart(2, '0')}`;
            }

            // แปลงจากรูปแบบไทย เช่น "24 มี.ค. 2546" หรือ "3 ม.ค. 2568"
            const thaiMonths = {
                'ม.ค.': '01', 'มกราคม': '01',
                'ก.พ.': '02', 'กุมภาพันธ์': '02',
                'มี.ค.': '03', 'มีนาคม': '03',
                'เม.ย.': '04', 'เมษายน': '04',
                'พ.ค.': '05', 'พฤษภาคม': '05',
                'มิ.ย.': '06', 'มิถุนายน': '06',
                'ก.ค.': '07', 'กรกฎาคม': '07',
                'ส.ค.': '08', 'สิงหาคม': '08',
                'ก.ย.': '09', 'กันยายน': '09',
                'ต.ค.': '10', 'ตุลาคม': '10',
                'พ.ย.': '11', 'พฤศจิกายน': '11',
                'ธ.ค.': '12', 'ธันวาคม': '12'
            };

            for (const [thMonth, mmNum] of Object.entries(thaiMonths)) {
                if (str.includes(thMonth)) {
                    const parts = str.split(/\s+/);
                    const day = parts[0] ? parts[0].replace(/\D/g, '') : '';
                    // หาปี (ตัวเลข 4 หลักสุดท้าย)
                    const yearMatch = str.match(/(\d{4})/);
                    if (day && yearMatch) {
                        let year = parseInt(yearMatch[1]);
                        if (year > 2400) year -= 543; // แปลง พ.ศ. → ค.ศ.
                        return `${year}-${mmNum}-${day.padStart(2, '0')}`;
                    }
                }
            }

            // Fallback: ลอง parse ด้วย JS Date
            const d = new Date(str);
            if (!isNaN(d.getTime())) return d.toISOString().split('T')[0];
            return str;
        }

        // ประกอบที่อยู่เต็ม จาก fields ย่อย (ถ้ามี) หรือใช้ address ที่ iApp รวมมาให้
        let fullAddress = (raw.address || '').trim();
        if (!fullAddress) {
            const addrParts = [
                raw.house_no,
                raw.village ? `หมู่ ${raw.village}` : '',
                raw.village_no ? `หมู่ที่ ${raw.village_no}` : '',
                raw.lane ? `ซ.${raw.lane}` : '',
                raw.road ? `ถ.${raw.road}` : '',
                raw.sub_district ? `ต.${raw.sub_district}` : '',
                raw.district ? `อ.${raw.district}` : '',
                raw.province ? `จ.${raw.province}` : '',
                raw.postal_code || ''
            ].filter(p => p && p.trim());
            fullAddress = addrParts.join(' ');
        }

        const mappedData = {
            citizenId: (raw.id_number || '').replace(/\D/g, ''),
            prefix: prefix,
            firstName: firstName,
            lastName: lastName,
            firstNameEn: firstNameEn,
            lastNameEn: lastNameEn,
            gender: gender,
            birthdate: parseThaiDate(raw.th_dob),
            expiryDate: parseThaiDate(raw.th_expire),
            issueDate: parseThaiDate(raw.th_issue),
            address: fullAddress
        };

        console.log('OCR Mapped Data:', JSON.stringify(mappedData, null, 2));

        return res.json({
            success: true,
            message: 'ดึงข้อมูลจากบัตรประชาชนสำเร็จ',
            data: mappedData
        });

    } catch (err) {
        console.error('Scan ID Card Error:', err);
        return res.status(500).json({
            success: false,
            message: 'เกิดข้อผิดพลาดในการอ่านบัตรประชาชน: ' + err.message
        });
    }
});

// 4. Export Audit Logs (จำกัดสิทธิ์ Admin)
app.get('/api/logs/export/excel', checkAdminRole, async (req, res) => {
    try {
        const rows = await AuditLog.find({}).sort({ timestamp: -1 }).lean();

        const workbook = new ExcelJS.Workbook();
        const ws = workbook.addWorksheet('Audit Logs');

        ws.columns = [
            { header: 'รหัสระบบ (_id)', key: '_id', width: 25 },
            { header: 'วัน-เวลา', key: 'timestamp', width: 22 },
            { header: 'พนักงาน', key: 'staffName', width: 20 },
            { header: 'รายการ (Action)', key: 'action', width: 30 },
            { header: 'รายละเอียด (Detail)', key: 'detail', width: 80 }
        ];
        ws.getRow(1).font = { bold: true };

        for (const r of rows) {
            ws.addRow({
                _id: String(r._id || ''),
                timestamp: r.timestamp ? new Date(r.timestamp) : null,
                staffName: r.staffName || '-',
                action: r.action || '-',
                detail: r.detail || '-'
            });
        }

        ws.getColumn('timestamp').numFmt = 'dd/mm/yyyy hh:mm';

        res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
        res.setHeader('Content-Disposition', 'attachment; filename="AuditLogs.xlsx"');
        await workbook.xlsx.write(res);
        res.end();
    } catch (err) {
        console.error('Export Logs Error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

app.get('/api/dashboard/sales/overdue-claims', async (req, res) => {
    try {
        const cutoff = new Date(Date.now() - (5 * 24 * 60 * 60 * 1000));

        const overdue = await Claim.find({
            updatedAt: { $lt: cutoff },
            status: { $nin: ['รับเครื่องแล้ว', 'เสร็จสิ้น', 'ลูกค้ามารับเครื่องแล้ว'] }
        })
            .sort({ updatedAt: 1 })
            .lean();

        res.json({ items: overdue });
    } catch (err) {
        res.status(500).json({ message: err.message });
    }
});

app.get('/api/dashboard/sales/summary', async (req, res) => {
    try {
        const cutoff = new Date(Date.now() - (5 * 24 * 60 * 60 * 1000));
        const now = new Date();
        const overdueInstallmentCutoff = new Date(Date.now() - (5 * 24 * 60 * 60 * 1000));
        const endOfToday = new Date();
        endOfToday.setHours(23, 59, 59, 999);

        const [overdueClaims, pendingApprovals, unpaidPackages, installmentOverdue] = await Promise.all([
            Claim.countDocuments({
                updatedAt: { $lt: cutoff },
                status: { $nin: ['รับเครื่องแล้ว', 'เสร็จสิ้น', 'ลูกค้ามารับเครื่องแล้ว'] }
            }),
            Warranty.countDocuments({ approvalStatus: 'pending' }),
            Warranty.countDocuments({
                'payment.method': 'Full Payment',
                'payment.status': { $ne: 'Paid' },
                approvalStatus: { $ne: 'rejected' }
            }),
            Warranty.countDocuments({
                'payment.method': 'Installment',
                'warrantyDates.end': { $gte: now },
                'payment.schedule': {
                    $elemMatch: {
                        status: 'Pending',
                        dueDate: { $lte: endOfToday }
                    }
                }
            })
        ]);

        return res.json({
            overdueClaims,
            pendingApprovals,
            unpaidPackages,
            installmentOverdue
        });
    } catch (err) {
        return res.status(500).json({ message: err.message });
    }
});

app.get('/api/dashboard/sales/overdue-installments', async (req, res) => {
    try {
        const now = new Date();
        const endOfToday = new Date();
        endOfToday.setHours(23, 59, 59, 999);

        const warranties = await Warranty.find({
            'payment.method': 'Installment',
            'warrantyDates.end': { $gte: now },
            'payment.schedule': {
                $elemMatch: {
                    status: 'Pending',
                    dueDate: { $lte: endOfToday }
                }
            }
        }).sort({ createdAt: -1 }).lean();

        const results = warranties.map(w => {
            const overdueInstallments = (w.payment && Array.isArray(w.payment.schedule) ? w.payment.schedule : [])
                .filter(s => s && s.status === 'Pending' && s.dueDate && new Date(s.dueDate) <= endOfToday)
                .map(s => {
                    const daysOverdue = Math.max(0, Math.floor((Date.now() - new Date(s.dueDate).getTime()) / 86400000));
                    return {
                        installmentNo: s.installmentNo,
                        amount: s.amount,
                        dueDate: s.dueDate,
                        daysOverdue,
                        callStatus: s.callStatus || 'Not Called',
                        calledDate: s.calledDate || null,
                        calledBy: s.calledBy || null,
                        callRemark: s.callRemark || ''
                    };
                });
            
            return {
                _id: w._id,
                policyNumber: w.policyNumber,
                customerName: `${w.customer?.firstName || ''} ${w.customer?.lastName || ''}`.trim(),
                phone: w.customer?.phone || '-',
                deviceModel: w.device?.model || '-',
                planName: w.package?.plan || '-',
                shopName: w.shopName || '-',
                overdueInstallments
            };
        });

        res.json({ success: true, data: results });
    } catch (err) {
        console.error('GET /api/dashboard/sales/overdue-installments error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

app.patch('/api/warranties/:id/installments/called', async (req, res) => {
    try {
        const { id } = req.params;
        const { staffName, remark } = req.body || {};
        
        const warranty = await Warranty.findById(id);
        if (!warranty) return res.status(404).json({ success: false, message: 'ไม่พบกรมธรรม์ดังกล่าว' });
        
        const endOfToday = new Date();
        endOfToday.setHours(23, 59, 59, 999);
        
        let updatedCount = 0;
        if (warranty.payment && Array.isArray(warranty.payment.schedule)) {
            warranty.payment.schedule.forEach(s => {
                if (s && s.status === 'Pending' && s.dueDate && new Date(s.dueDate) <= endOfToday) {
                    s.callStatus = 'Called';
                    s.calledDate = new Date();
                    s.calledBy = staffName || 'System';
                    s.callRemark = remark || '';
                    updatedCount++;
                }
            });
        }
        
        if (updatedCount > 0) {
            await warranty.save();
            await logAction('Call Customer', `โทรติดตามค่างวดค้างชำระของสัญญา ${warranty.policyNumber} (ลูกค้า: ${warranty.customer?.firstName || ''} ${warranty.customer?.lastName || ''})${remark ? ' - หมายเหตุ: ' + remark : ''}`, staffName);
        }
        
        res.json({ success: true, message: `อัปเดตสถานะการโทร ${updatedCount} งวดเรียบร้อยแล้ว` });
    } catch (err) {
        console.error('PATCH /api/warranties/:id/installments/called error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});



app.get('/api/dashboard/approver/pending-warranties', async (req, res) => {
    try {
        const items = await Warranty.find({ approvalStatus: 'pending' })
            .sort({ createdAt: -1 })
            .lean();

        res.json({ count: items.length, items });
    } catch (err) {
        res.status(500).json({ message: err.message });
    }
});

// Helper to normalize InstallmentPlan (Package Config) document
function normalizePackageConfigDoc(doc) {
    if (!doc) return doc;
    const pkgPrice = Number(doc.packagePrice || 0);
    const base3 = Math.floor(pkgPrice / 3);
    const rem3 = pkgPrice - (base3 * 3);
    const hasCustom3 = doc.threeInstallments &&
        Number.isFinite(Number(doc.threeInstallments.inst1)) &&
        Number.isFinite(Number(doc.threeInstallments.inst2)) &&
        Number.isFinite(Number(doc.threeInstallments.inst3));

    const threeInstallments = hasCustom3
        ? {
            inst1: Number(doc.threeInstallments.inst1),
            inst2: Number(doc.threeInstallments.inst2),
            inst3: Number(doc.threeInstallments.inst3),
            isCustom: Boolean(doc.threeInstallments.isCustom)
        }
        : {
            inst1: base3 + rem3,
            inst2: base3,
            inst3: base3,
            isCustom: false
        };

    return {
        ...doc,
        downPayment: Number(doc.downPayment ?? 0),
        financedAmount: Number(doc.financedAmount ?? Math.max(0, pkgPrice - Number(doc.downPayment ?? 0))),
        threeInstallments,
        isActive: doc.isActive !== false
    };
}

// Finance Rates & Package Management API
app.get('/api/finance-rates', async (req, res) => {
    try {
        const includeInactive = req.query.includeInactive === 'true';
        let rates = await InstallmentPlan.find().sort({ minDeviceValue: 1 }).lean();

        // If empty, seed with default 10 packages (downPayment: 0 as per standard)
        if (rates.length === 0) {
            const defaultRates = [
                { tierName: "Package 1", minDeviceValue: 0, maxDeviceValue: 5000, packagePrice: 699, downPayment: 0, financedAmount: 699, isActive: true, threeInstallments: { inst1: 233, inst2: 233, inst3: 233, isCustom: false }, installmentPlans: [{ months: 6, monthlyAmount: 160 }, { months: 10, monthlyAmount: 100 }, { months: 12, monthlyAmount: 60 }, { months: 15, monthlyAmount: 60 }, { months: 18, monthlyAmount: 60 }] },
                { tierName: "Package 2", minDeviceValue: 5001, maxDeviceValue: 10000, packagePrice: 899, downPayment: 0, financedAmount: 899, isActive: true, threeInstallments: { inst1: 301, inst2: 299, inst3: 299, isCustom: false }, installmentPlans: [{ months: 6, monthlyAmount: 180 }, { months: 10, monthlyAmount: 120 }, { months: 12, monthlyAmount: 80 }, { months: 15, monthlyAmount: 80 }, { months: 18, monthlyAmount: 80 }] },
                { tierName: "Package 3", minDeviceValue: 10001, maxDeviceValue: 15000, packagePrice: 1099, downPayment: 0, financedAmount: 1099, isActive: true, threeInstallments: { inst1: 367, inst2: 366, inst3: 366, isCustom: false }, installmentPlans: [{ months: 6, monthlyAmount: 200 }, { months: 10, monthlyAmount: 140 }, { months: 12, monthlyAmount: 100 }, { months: 15, monthlyAmount: 100 }, { months: 18, monthlyAmount: 100 }] },
                { tierName: "Package 4", minDeviceValue: 15001, maxDeviceValue: 20000, packagePrice: 1299, downPayment: 0, financedAmount: 1299, isActive: true, threeInstallments: { inst1: 433, inst2: 433, inst3: 433, isCustom: false }, installmentPlans: [{ months: 6, monthlyAmount: 240 }, { months: 10, monthlyAmount: 160 }, { months: 12, monthlyAmount: 120 }, { months: 15, monthlyAmount: 120 }, { months: 18, monthlyAmount: 120 }] },
                { tierName: "Package 5", minDeviceValue: 20001, maxDeviceValue: 25000, packagePrice: 1499, downPayment: 0, financedAmount: 1499, isActive: true, threeInstallments: { inst1: 501, inst2: 499, inst3: 499, isCustom: false }, installmentPlans: [{ months: 6, monthlyAmount: 270 }, { months: 10, monthlyAmount: 180 }, { months: 12, monthlyAmount: 150 }, { months: 15, monthlyAmount: 150 }, { months: 18, monthlyAmount: 150 }] },
                { tierName: "Package 6", minDeviceValue: 25001, maxDeviceValue: 30000, packagePrice: 1699, downPayment: 0, financedAmount: 1699, isActive: true, threeInstallments: { inst1: 567, inst2: 566, inst3: 566, isCustom: false }, installmentPlans: [{ months: 6, monthlyAmount: 320 }, { months: 10, monthlyAmount: 190 }, { months: 12, monthlyAmount: 180 }, { months: 15, monthlyAmount: 180 }, { months: 18, monthlyAmount: 180 }] },
                { tierName: "Package 7", minDeviceValue: 30001, maxDeviceValue: 35000, packagePrice: 1899, downPayment: 0, financedAmount: 1899, isActive: true, threeInstallments: { inst1: 633, inst2: 633, inst3: 633, isCustom: false }, installmentPlans: [{ months: 6, monthlyAmount: 350 }, { months: 10, monthlyAmount: 210 }, { months: 12, monthlyAmount: 190 }, { months: 15, monthlyAmount: 190 }, { months: 18, monthlyAmount: 190 }] },
                { tierName: "Package 8", minDeviceValue: 35001, maxDeviceValue: 40000, packagePrice: 2099, downPayment: 0, financedAmount: 2099, isActive: true, threeInstallments: { inst1: 701, inst2: 699, inst3: 699, isCustom: false }, installmentPlans: [{ months: 6, monthlyAmount: 390 }, { months: 10, monthlyAmount: 230 }, { months: 12, monthlyAmount: 200 }, { months: 15, monthlyAmount: 200 }, { months: 18, monthlyAmount: 200 }] },
                { tierName: "Package 9", minDeviceValue: 40001, maxDeviceValue: 45000, packagePrice: 2299, downPayment: 0, financedAmount: 2299, isActive: true, threeInstallments: { inst1: 767, inst2: 766, inst3: 766, isCustom: false }, installmentPlans: [{ months: 6, monthlyAmount: 420 }, { months: 10, monthlyAmount: 270 }, { months: 12, monthlyAmount: 250 }, { months: 15, monthlyAmount: 250 }, { months: 18, monthlyAmount: 250 }] },
                { tierName: "Package 10", minDeviceValue: 45001, maxDeviceValue: 50000, packagePrice: 2499, downPayment: 0, financedAmount: 2499, isActive: true, threeInstallments: { inst1: 833, inst2: 833, inst3: 833, isCustom: false }, installmentPlans: [{ months: 6, monthlyAmount: 490 }, { months: 10, monthlyAmount: 300 }, { months: 12, monthlyAmount: 270 }, { months: 15, monthlyAmount: 270 }, { months: 18, monthlyAmount: 270 }] }
            ];
            const inserted = await InstallmentPlan.insertMany(defaultRates);
            rates = inserted.map(d => d.toObject());
        }

        const normalized = rates.map(normalizePackageConfigDoc);
        const filtered = includeInactive ? normalized : normalized.filter(r => r.isActive !== false);

        res.json({ success: true, rates: filtered });
    } catch (err) {
        res.status(500).json({ success: false, message: err.message });
    }
});

// Create a New Package Configuration (Only affects future calculations & new registrations)
app.post('/api/packages-config', async (req, res) => {
    try {
        const {
            tierName,
            minDeviceValue,
            maxDeviceValue,
            packagePrice,
            downPayment,
            installmentPlans,
            threeInstallments,
            isActive,
            staffName
        } = req.body;

        const cleanName = String(tierName || '').trim();
        if (!cleanName) {
            return res.status(400).json({ success: false, message: 'กรุณาระบุชื่อแพ็กเกจ (เช่น Package 11)' });
        }

        const escapedName = cleanName.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
        const duplicate = await InstallmentPlan.findOne({
            tierName: { $regex: new RegExp(`^${escapedName}$`, 'i') }
        }).lean();

        if (duplicate) {
            return res.status(400).json({ success: false, message: `มีแพ็กเกจชื่อ "${cleanName}" อยู่ในระบบแล้ว กรุณาใช้ชื่ออื่น` });
        }

        const cleanPrice = Number(packagePrice);
        const cleanMin = Number(minDeviceValue);
        const cleanMax = Number(maxDeviceValue);
        const cleanDown = Math.max(0, Number(downPayment ?? 0));

        if (!Number.isFinite(cleanPrice) || cleanPrice <= 0) {
            return res.status(400).json({ success: false, message: 'กรุณาระบุราคาแพ็กเกจที่มากกว่า 0 บาท' });
        }
        if (!Number.isFinite(cleanMin) || cleanMin < 0 || !Number.isFinite(cleanMax) || cleanMax <= 0 || cleanMin > cleanMax) {
            return res.status(400).json({ success: false, message: 'ช่วงราคาเครื่อง (70%) ไม่ถูกต้อง (ค่าเริ่มต้นต้องไม่เกินค่าสูงสุด)' });
        }

        const base3 = Math.floor(cleanPrice / 3);
        const rem3 = cleanPrice - (base3 * 3);
        let finalThree = {
            inst1: base3 + rem3,
            inst2: base3,
            inst3: base3,
            isCustom: false
        };

        if (threeInstallments &&
            Number.isFinite(Number(threeInstallments.inst1)) &&
            Number.isFinite(Number(threeInstallments.inst2)) &&
            Number.isFinite(Number(threeInstallments.inst3))) {
            const i1 = Math.max(0, Math.round(Number(threeInstallments.inst1)));
            const i2 = Math.max(0, Math.round(Number(threeInstallments.inst2)));
            const i3 = Math.max(0, Math.round(Number(threeInstallments.inst3)));
            const isCustom = (i1 !== (base3 + rem3)) || (i2 !== base3) || (i3 !== base3);
            finalThree = { inst1: i1, inst2: i2, inst3: i3, isCustom };
        }

        let finalPlans = [
            { months: 6, monthlyAmount: 0 },
            { months: 10, monthlyAmount: 0 },
            { months: 12, monthlyAmount: 0 },
            { months: 15, monthlyAmount: 0 },
            { months: 18, monthlyAmount: 0 }
        ];
        if (Array.isArray(installmentPlans) && installmentPlans.length > 0) {
            finalPlans = installmentPlans
                .map(p => ({
                    months: Number(p.months),
                    monthlyAmount: Math.max(0, Number(p.monthlyAmount || 0))
                }))
                .filter(p => Number.isFinite(p.months) && p.months > 0)
                .sort((a, b) => a.months - b.months);
        }

        const created = await InstallmentPlan.create({
            tierName: cleanName,
            minDeviceValue: cleanMin,
            maxDeviceValue: cleanMax,
            packagePrice: cleanPrice,
            downPayment: cleanDown,
            financedAmount: Math.max(0, cleanPrice - cleanDown),
            installmentPlans: finalPlans,
            threeInstallments: finalThree,
            isActive: isActive !== undefined ? Boolean(isActive) : true,
            updatedBy: staffName || 'Admin',
            updatedAt: new Date()
        });

        const createdObj = created.toObject();

        await recordAuditLog(req, {
            module: 'PACKAGES',
            actionType: 'CREATE',
            action: 'เพิ่มแพ็กเกจใหม่',
            detail: `เพิ่มแพ็กเกจใหม่ ${cleanName}: ราคา ${cleanPrice} บ., วงเงิน ${cleanMin.toLocaleString()}-${cleanMax.toLocaleString()} บ., ดาวน์ ${cleanDown} บ., ผ่อน 3 งวด (${finalThree.inst1}/${finalThree.inst2}/${finalThree.inst3})`,
            targetId: cleanName,
            targetType: 'InstallmentPlan'
        });

        if (io) {
            io.emit('packages_config_updated', { package: normalizePackageConfigDoc(createdObj) });
        }

        res.status(201).json({
            success: true,
            message: `เพิ่มแพ็กเกจ "${cleanName}" เรียบร้อยแล้ว`,
            package: normalizePackageConfigDoc(createdObj)
        });
    } catch (err) {
        console.error('POST /api/packages-config error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// Bulk Update All Package Configurations at Once (Only affects future calculations & new registrations)
app.put('/api/packages-config-bulk', async (req, res) => {
    try {
        const { packages, staffName } = req.body;
        if (!Array.isArray(packages) || packages.length === 0) {
            return res.status(400).json({ success: false, message: 'ไม่พบรายการแพ็กเกจที่ต้องการบันทึก' });
        }

        const existingDocs = await InstallmentPlan.find().lean();
        const existingMap = new Map(existingDocs.map(d => [String(d._id), d]));

        const bulkOps = [];
        const changeSummaries = [];

        for (const item of packages) {
            const pkgId = String(item._id || '').trim();
            const existing = existingMap.get(pkgId);
            if (!existing) continue;

            const cleanPrice = Number(item.packagePrice);
            const cleanMin = Number(item.minDeviceValue);
            const cleanMax = Number(item.maxDeviceValue);
            const cleanDown = Math.max(0, Number(item.downPayment ?? 0));
            const labelName = existing.tierName || item.tierName || 'Package';

            if (!Number.isFinite(cleanPrice) || cleanPrice <= 0) {
                return res.status(400).json({
                    success: false,
                    message: `[${labelName}] กรุณาระบุราคาแพ็กเกจที่มากกว่า 0 บาท`
                });
            }
            if (!Number.isFinite(cleanMin) || cleanMin < 0 || !Number.isFinite(cleanMax) || cleanMax <= 0 || cleanMin > cleanMax) {
                return res.status(400).json({
                    success: false,
                    message: `[${labelName}] ช่วงราคาเครื่อง (70%) ไม่ถูกต้อง (ขั้นต่ำต้องไม่เกินสูงสุด)`
                });
            }

            const base3 = Math.floor(cleanPrice / 3);
            const rem3 = cleanPrice - (base3 * 3);
            let finalThree = {
                inst1: base3 + rem3,
                inst2: base3,
                inst3: base3,
                isCustom: false
            };

            if (item.threeInstallments &&
                Number.isFinite(Number(item.threeInstallments.inst1)) &&
                Number.isFinite(Number(item.threeInstallments.inst2)) &&
                Number.isFinite(Number(item.threeInstallments.inst3))) {
                const i1 = Math.max(0, Math.round(Number(item.threeInstallments.inst1)));
                const i2 = Math.max(0, Math.round(Number(item.threeInstallments.inst2)));
                const i3 = Math.max(0, Math.round(Number(item.threeInstallments.inst3)));
                const isCustom = (i1 !== (base3 + rem3)) || (i2 !== base3) || (i3 !== base3);
                finalThree = { inst1: i1, inst2: i2, inst3: i3, isCustom };
            }

            let finalPlans = existing.installmentPlans || [];
            if (Array.isArray(item.installmentPlans) && item.installmentPlans.length > 0) {
                finalPlans = item.installmentPlans
                    .map(p => ({
                        months: Number(p.months),
                        monthlyAmount: Math.max(0, Number(p.monthlyAmount || 0))
                    }))
                    .filter(p => Number.isFinite(p.months) && p.months > 0)
                    .sort((a, b) => a.months - b.months);
            }

            const nextActive = item.isActive !== undefined ? Boolean(item.isActive) : (existing.isActive !== false);
            const updatePayload = {
                minDeviceValue: cleanMin,
                maxDeviceValue: cleanMax,
                packagePrice: cleanPrice,
                downPayment: cleanDown,
                financedAmount: Math.max(0, cleanPrice - cleanDown),
                installmentPlans: finalPlans,
                threeInstallments: finalThree,
                isActive: nextActive,
                updatedBy: staffName || 'Admin',
                updatedAt: new Date()
            };

            // Check if anything actually changed for audit log summary
            const oldNorm = normalizePackageConfigDoc(existing);
            const oldPlansStr = JSON.stringify((oldNorm.installmentPlans || []).map(p => `${p.months}:${p.monthlyAmount}`));
            const newPlansStr = JSON.stringify(finalPlans.map(p => `${p.months}:${p.monthlyAmount}`));
            const hasDiff =
                Number(oldNorm.packagePrice) !== cleanPrice ||
                Number(oldNorm.minDeviceValue) !== cleanMin ||
                Number(oldNorm.maxDeviceValue) !== cleanMax ||
                Number(oldNorm.downPayment) !== cleanDown ||
                Boolean(oldNorm.isActive) !== nextActive ||
                Number(oldNorm.threeInstallments?.inst1) !== finalThree.inst1 ||
                Number(oldNorm.threeInstallments?.inst2) !== finalThree.inst2 ||
                Number(oldNorm.threeInstallments?.inst3) !== finalThree.inst3 ||
                oldPlansStr !== newPlansStr;

            if (hasDiff) {
                changeSummaries.push(
                    `${labelName} (ราคา ${cleanPrice}฿, วงเงิน ${cleanMin.toLocaleString()}-${cleanMax.toLocaleString()}฿, 3งวด ${finalThree.inst1}/${finalThree.inst2}/${finalThree.inst3})`
                );
            }

            bulkOps.push({
                updateOne: {
                    filter: { _id: existing._id },
                    update: { $set: updatePayload }
                }
            });
        }

        if (bulkOps.length > 0) {
            await InstallmentPlan.bulkWrite(bulkOps);
        }

        await recordAuditLog(req, {
            module: 'PACKAGES',
            actionType: 'UPDATE',
            action: 'แก้ไขข้อมูลทุกแพ็กเกจพร้อมกัน (Bulk Edit)',
            detail: changeSummaries.length > 0
                ? `อัปเดตแพ็กเกจพร้อมกัน ${changeSummaries.length} รายการ: ${changeSummaries.join(' | ')}`
                : `บันทึกตรวจสอบตารางทุกแพ็กเกจ (${bulkOps.length} รายการ)`,
            targetId: 'ALL_PACKAGES',
            targetType: 'InstallmentPlan'
        });

        if (io) {
            io.emit('packages_config_updated', { bulk: true });
        }

        res.json({
            success: true,
            message: `บันทึกข้อมูลทั้ง ${bulkOps.length} แพ็กเกจเรียบร้อยแล้ว (มีผลเฉพาะรายการใหม่เท่านั้น)`,
            updatedCount: changeSummaries.length
        });
    } catch (err) {
        console.error('PUT /api/packages-config-bulk error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// Update a Package Configuration (Only affects future calculations & new registrations)
app.put('/api/packages-config/:id', async (req, res) => {
    try {
        const pkgId = req.params.id;
        const existing = await InstallmentPlan.findById(pkgId).lean();
        if (!existing) {
            return res.status(404).json({ success: false, message: 'ไม่พบข้อมูลแพ็กเกจที่ต้องการแก้ไข' });
        }

        const {
            tierName,
            minDeviceValue,
            maxDeviceValue,
            packagePrice,
            downPayment,
            installmentPlans,
            threeInstallments,
            isActive,
            staffName
        } = req.body;

        const cleanPrice = Number(packagePrice);
        const cleanMin = Number(minDeviceValue);
        const cleanMax = Number(maxDeviceValue);
        const cleanDown = Math.max(0, Number(downPayment ?? 0));

        if (!Number.isFinite(cleanPrice) || cleanPrice <= 0) {
            return res.status(400).json({ success: false, message: 'กรุณาระบุราคาแพ็กเกจที่มากกว่า 0 บาท' });
        }
        if (!Number.isFinite(cleanMin) || cleanMin < 0 || !Number.isFinite(cleanMax) || cleanMax <= 0 || cleanMin > cleanMax) {
            return res.status(400).json({ success: false, message: 'ช่วงราคาเครื่อง (70%) ไม่ถูกต้อง (ค่าเริ่มต้นต้องไม่เกินค่าสูงสุด)' });
        }

        const base3 = Math.floor(cleanPrice / 3);
        const rem3 = cleanPrice - (base3 * 3);
        let finalThree = {
            inst1: base3 + rem3,
            inst2: base3,
            inst3: base3,
            isCustom: false
        };

        if (threeInstallments &&
            Number.isFinite(Number(threeInstallments.inst1)) &&
            Number.isFinite(Number(threeInstallments.inst2)) &&
            Number.isFinite(Number(threeInstallments.inst3))) {
            const i1 = Math.max(0, Math.round(Number(threeInstallments.inst1)));
            const i2 = Math.max(0, Math.round(Number(threeInstallments.inst2)));
            const i3 = Math.max(0, Math.round(Number(threeInstallments.inst3)));
            const isCustom = (i1 !== (base3 + rem3)) || (i2 !== base3) || (i3 !== base3);
            finalThree = { inst1: i1, inst2: i2, inst3: i3, isCustom };
        }

        let finalPlans = existing.installmentPlans || [];
        if (Array.isArray(installmentPlans) && installmentPlans.length > 0) {
            finalPlans = installmentPlans
                .map(p => ({
                    months: Number(p.months),
                    monthlyAmount: Math.max(0, Number(p.monthlyAmount || 0))
                }))
                .filter(p => Number.isFinite(p.months) && p.months > 0)
                .sort((a, b) => a.months - b.months);
        }

        const updatePayload = {
            tierName: (tierName && String(tierName).trim()) ? String(tierName).trim() : existing.tierName,
            minDeviceValue: cleanMin,
            maxDeviceValue: cleanMax,
            packagePrice: cleanPrice,
            downPayment: cleanDown,
            financedAmount: Math.max(0, cleanPrice - cleanDown),
            installmentPlans: finalPlans,
            threeInstallments: finalThree,
            isActive: isActive !== undefined ? Boolean(isActive) : (existing.isActive !== false),
            updatedBy: staffName || 'Admin',
            updatedAt: new Date()
        };

        const updated = await InstallmentPlan.findByIdAndUpdate(
            pkgId,
            { $set: updatePayload },
            { new: true }
        ).lean();

        await recordAuditLog(req, {
            module: 'PACKAGES',
            actionType: 'UPDATE',
            action: 'แก้ไขการตั้งค่าแพ็กเกจ',
            detail: `แก้ไขแพ็กเกจ ${updatePayload.tierName}: ราคา ${existing.packagePrice} -> ${cleanPrice} บ., วงเงิน ${existing.maxDeviceValue} -> ${cleanMax} บ., ดาวน์ ${existing.downPayment ?? 0} -> ${cleanDown} บ., ผ่อน 3 งวด (${finalThree.inst1}/${finalThree.inst2}/${finalThree.inst3})`,
            targetId: updatePayload.tierName,
            targetType: 'InstallmentPlan'
        });

        if (io) {
            io.emit('packages_config_updated', { package: normalizePackageConfigDoc(updated) });
        }

        res.json({
            success: true,
            message: 'บันทึกข้อมูลแพ็กเกจเรียบร้อยแล้ว (มีผลเฉพาะรายการใหม่เท่านั้น)',
            package: normalizePackageConfigDoc(updated)
        });
    } catch (err) {
        console.error('PUT /api/packages-config/:id error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// Quick Toggle Active/Inactive Status for a Package
app.patch('/api/packages-config/:id/toggle', async (req, res) => {
    try {
        const pkgId = req.params.id;
        const existing = await InstallmentPlan.findById(pkgId).lean();
        if (!existing) {
            return res.status(404).json({ success: false, message: 'ไม่พบข้อมูลแพ็กเกจ' });
        }

        const nextActive = req.body.isActive !== undefined ? Boolean(req.body.isActive) : !(existing.isActive !== false);
        const updated = await InstallmentPlan.findByIdAndUpdate(
            pkgId,
            {
                $set: {
                    isActive: nextActive,
                    updatedBy: req.body.staffName || 'Admin',
                    updatedAt: new Date()
                }
            },
            { new: true }
        ).lean();

        await recordAuditLog(req, {
            module: 'PACKAGES',
            actionType: 'STATUS_CHANGE',
            action: nextActive ? 'เปิดการขายแพ็กเกจ' : 'ปิดการขายแพ็กเกจ',
            detail: `${nextActive ? 'เปิดใช้งาน' : 'ปิดการขาย'} แพ็กเกจ ${existing.tierName}`,
            targetId: existing.tierName,
            targetType: 'InstallmentPlan'
        });

        if (io) {
            io.emit('packages_config_updated', { package: normalizePackageConfigDoc(updated) });
        }

        res.json({
            success: true,
            message: `${nextActive ? 'เปิดการขาย' : 'ปิดการขาย'} ${existing.tierName} เรียบร้อยแล้ว`,
            package: normalizePackageConfigDoc(updated)
        });
    } catch (err) {
        console.error('PATCH /api/packages-config/:id/toggle error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// Staff Registration
app.post('/api/register', async (req, res) => {
    try {
        const { staffName, staffPosition, username, password, role } = req.body;
        console.log('Registering staff:', { staffName, staffPosition, username, role });

        // Check if username exists
        const existingStaff = await Staff.findOne({ username });
        if (existingStaff) {
            return res.status(400).json({ success: false, message: 'Username already exists' });
        }

        const staffId = 'STF' + Math.floor(Math.random() * 1000).toString().padStart(3, '0');
        const newStaff = new Staff({ staffId, staffName, staffPosition, username, password, role: role || 'sales' });
        await newStaff.save();

        res.status(201).json({ success: true, user: { staffName, staffId, staffPosition } });
    } catch (err) {
        res.status(500).json({ success: false, message: err.message });
    }
});

// Login (Database-backed) with Detailed Audit Logging
app.post('/api/login', async (req, res) => {
    try {
        const { username, password } = req.body;

        // Find staff in database
        const staff = await Staff.findOne({ username, password });

        if (staff) {
            if (staff.status === 'suspended') {
                await recordAuditLog(req, {
                    module: 'AUTH',
                    actionType: 'LOGIN_FAILED',
                    action: 'เข้าสู่ระบบไม่สำเร็จ (บัญชีถูกระงับ)',
                    detail: `พยายามเข้าสู่ระบบด้วยบัญชีที่ถูกระงับการใช้งาน: ${username}`,
                    targetId: staff.staffId,
                    targetType: 'Staff',
                    staffOverride: { staffId: staff.staffId, username, staffName: staff.staffName, role: staff.role, shopName: staff.role === 'sales' ? (staff.shopName || '') : 'EasyCare' }
                });
                return res.status(403).json({ success: false, message: 'บัญชีผู้ใช้นี้ถูกระงับการใช้งาน กรุณาติดต่อผู้ดูแลระบบ' });
            }

            await recordAuditLog(req, {
                module: 'AUTH',
                actionType: 'LOGIN',
                action: 'เข้าสู่ระบบสำเร็จ',
                detail: `พนักงาน ${staff.staffName} (${staff.staffPosition || staff.role}) เข้าสู่ระบบสำเร็จ`,
                targetId: staff.staffId,
                targetType: 'Staff',
                staffOverride: { staffId: staff.staffId, username: staff.username, staffName: staff.staffName, role: staff.role, shopName: staff.role === 'sales' ? (staff.shopName || '') : 'EasyCare' }
            });

            res.json({
                success: true,
                user: { 
                    staffName: staff.staffName, 
                    staffId: staff.staffId, 
                    staffPosition: staff.staffPosition, 
                    role: staff.role,
                    username: staff.username,
                    shopName: staff.role === 'sales' ? (staff.shopName || '') : 'EasyCare'
                }
            });
        } else {
            // Fallback for admin if no staff exists yet
            if (username === 'admin' && password === '1234') {
                await recordAuditLog(req, {
                    module: 'AUTH',
                    actionType: 'LOGIN',
                    action: 'เข้าสู่ระบบสำเร็จ (Admin Fallback)',
                    detail: 'ผู้ดูแลระบบสำรอง (admin fallback) เข้าสู่ระบบสำเร็จ',
                    targetId: 'STF000',
                    targetType: 'Staff',
                    staffOverride: { staffId: 'STF000', username: 'admin', staffName: 'Admin', role: 'admin', shopName: 'EasyCare' }
                });
                return res.json({
                    success: true,
                    user: { staffName: 'Admin', staffId: 'STF000', role: 'admin', username: 'admin', shopName: 'EasyCare' }
                });
            }

            await recordAuditLog(req, {
                module: 'AUTH',
                actionType: 'LOGIN_FAILED',
                action: 'เข้าสู่ระบบไม่สำเร็จ (รหัสผ่านไม่ถูกต้อง)',
                detail: `พยายามเข้าสู่ระบบด้วยชื่อผู้ใช้: "${username || 'ไม่ระบุ'}" แต่รหัสผ่านไม่ถูกต้องหรือไม่มีบัญชีในระบบ`,
                targetId: username || '',
                targetType: 'Auth',
                staffOverride: { username: username || '', staffName: 'ผู้ไม่ประสงค์ออกนาม', role: 'unknown' }
            });

            res.status(401).json({ success: false, message: 'Invalid credentials' });
        }
    } catch (err) {
        res.status(500).json({ success: false, message: err.message });
    }
});

// Logout (Audit Logged)
app.post('/api/logout', async (req, res) => {
    try {
        await recordAuditLog(req, {
            module: 'AUTH',
            actionType: 'LOGOUT',
            action: 'ออกจากระบบ',
            detail: 'ผู้ใช้งานได้ทำการออกจากระบบ (Logout)'
        });
        res.json({ success: true, message: 'Logged out successfully' });
    } catch (err) {
        res.status(500).json({ success: false, message: err.message });
    }
});

// Middleware to check Admin Role (simplified for this context)
function checkAdminRole(req, res, next) {
    // In a real app we'd use JWT. Here, since it's a simple app, we can expect the role in headers
    const userRole = req.headers['x-user-role'];
    if (userRole !== 'admin') {
        return res.status(403).json({ success: false, message: 'Forbidden: Admin access required' });
    }
    next();
}

// Middleware to check Audit Log Access (Admin or roles permitted in dynamic menu permissions)
async function checkAuditLogAccess(req, res, next) {
    const userRole = req.headers['x-user-role'] || 'sales';
    if (userRole === 'admin') return next();

    try {
        const setting = await SystemSetting.findOne({ key: 'menu_permissions' }).lean();
        const list = (setting && Array.isArray(setting.value)) ? setting.value : DEFAULT_SYSTEM_MENU_PERMISSIONS;
        const auditMenu = list.find(m => m.id === 'nav-audit-logs');
        if (auditMenu && auditMenu.enabled !== false && Array.isArray(auditMenu.roles) && auditMenu.roles.includes(userRole)) {
            return next();
        }
    } catch (e) {
        console.error('checkAuditLogAccess error:', e);
    }
    return res.status(403).json({ success: false, message: 'Forbidden: Access to audit logs required' });
}

// ═══════════════════════════════════════════════════════════════════
// AUDIT LOG API SUITE (Comprehensive Staff Activity Tracking)
// ═══════════════════════════════════════════════════════════════════

// 1. GET /api/audit-logs - Advanced Filter & Pagination Query
app.get('/api/audit-logs', checkAuditLogAccess, async (req, res) => {
    try {
        const page = Math.max(1, parseInt(req.query.page) || 1);
        const limit = Math.min(100, Math.max(5, parseInt(req.query.limit) || 25));
        const skip = (page - 1) * limit;

        const filter = {};

        // Module filter
        if (req.query.module && req.query.module !== 'ALL') {
            filter.module = req.query.module;
        }

        // ActionType filter
        if (req.query.actionType && req.query.actionType !== 'ALL') {
            filter.actionType = req.query.actionType;
        }

        // Role filter
        if (req.query.role && req.query.role !== 'ALL') {
            filter.role = req.query.role;
        }

        // Shop/Branch filter
        if (req.query.shop && req.query.shop !== 'ALL') {
            filter.shopName = req.query.shop;
        }

        // Specific Staff (by staffId, username or staffName)
        if (req.query.staffId) {
            filter.staffId = req.query.staffId;
        } else if (req.query.username) {
            filter.username = req.query.username;
        } else if (req.query.staffName && req.query.staffName !== 'ALL') {
            filter.staffName = req.query.staffName;
        }

        // Date range filter
        if (req.query.startDate || req.query.endDate) {
            filter.timestamp = {};
            if (req.query.startDate) {
                const s = new Date(req.query.startDate);
                s.setHours(0, 0, 0, 0);
                filter.timestamp.$gte = s;
            }
            if (req.query.endDate) {
                const e = new Date(req.query.endDate);
                e.setHours(23, 59, 59, 999);
                filter.timestamp.$lte = e;
            }
        }

        // Keyword Search across multiple fields
        if (req.query.search && req.query.search.trim()) {
            const regex = new RegExp(req.query.search.trim(), 'i');
            filter.$or = [
                { action: regex },
                { detail: regex },
                { staffName: regex },
                { username: regex },
                { targetId: regex },
                { ipAddress: regex },
                { shopName: regex }
            ];
        }

        const [totalRecords, logs] = await Promise.all([
            AuditLog.countDocuments(filter),
            AuditLog.find(filter)
                .sort({ timestamp: -1 })
                .skip(skip)
                .limit(limit)
                .lean()
        ]);

        const totalPages = Math.ceil(totalRecords / limit) || 1;

        res.json({
            success: true,
            logs,
            pagination: {
                totalRecords,
                currentPage: page,
                totalPages,
                limit
            }
        });
    } catch (err) {
        console.error('Audit Log Query Error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// 2. GET /api/audit-logs/stats - Real-time KPI Cards & Activity Metrics
app.get('/api/audit-logs/stats', checkAuditLogAccess, async (req, res) => {
    try {
        const now = new Date();
        const startToday = new Date(now.getFullYear(), now.getMonth(), now.getDate(), 0, 0, 0);
        const endToday = new Date(now.getFullYear(), now.getMonth(), now.getDate(), 23, 59, 59, 999);

        const startYesterday = new Date(startToday.getTime() - 24 * 60 * 60 * 1000);
        const endYesterday = new Date(endToday.getTime() - 24 * 60 * 60 * 1000);

        const [
            totalToday,
            totalYesterday,
            activeStaffList,
            criticalActionsToday,
            loginSuccessToday,
            loginFailedToday,
            topStaffToday,
            moduleStats
        ] = await Promise.all([
            AuditLog.countDocuments({ timestamp: { $gte: startToday, $lte: endToday } }),
            AuditLog.countDocuments({ timestamp: { $gte: startYesterday, $lte: endYesterday } }),
            AuditLog.distinct('staffName', {
                timestamp: { $gte: startToday, $lte: endToday },
                staffName: { $nin: ['System', '', 'ผู้ไม่ประสงค์ออกนาม'] }
            }),
            AuditLog.countDocuments({
                timestamp: { $gte: startToday, $lte: endToday },
                actionType: { $in: ['DELETE', 'REJECT', 'LOGIN_FAILED', 'SETTINGS_CHANGE'] }
            }),
            AuditLog.countDocuments({
                timestamp: { $gte: startToday, $lte: endToday },
                actionType: 'LOGIN'
            }),
            AuditLog.countDocuments({
                timestamp: { $gte: startToday, $lte: endToday },
                actionType: 'LOGIN_FAILED'
            }),
            AuditLog.aggregate([
                { $match: { timestamp: { $gte: startToday, $lte: endToday }, staffName: { $ne: 'System' } } },
                { $group: { _id: '$staffName', count: { $sum: 1 }, role: { $first: '$role' }, shopName: { $first: '$shopName' } } },
                { $sort: { count: -1 } },
                { $limit: 5 }
            ]),
            AuditLog.aggregate([
                { $match: { timestamp: { $gte: startToday, $lte: endToday } } },
                { $group: { _id: '$module', count: { $sum: 1 } } },
                { $sort: { count: -1 } }
            ])
        ]);

        const growthPercent = totalYesterday > 0 
            ? Math.round(((totalToday - totalYesterday) / totalYesterday) * 100) 
            : (totalToday > 0 ? 100 : 0);

        res.json({
            success: true,
            stats: {
                totalToday,
                totalYesterday,
                growthPercent,
                activeStaffCount: activeStaffList.length,
                criticalActionsToday,
                loginSuccessToday,
                loginFailedToday,
                topStaffToday,
                moduleStats
            }
        });
    } catch (err) {
        console.error('Audit Log Stats Error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// 3. GET /api/audit-logs/staff-list - Distinct List of Active Staff for Dropdowns
app.get('/api/audit-logs/staff-list', checkAuditLogAccess, async (req, res) => {
    try {
        const staffDocs = await Staff.find({}, 'staffId staffName staffPosition username role shopName').lean();
        const distinctNames = await AuditLog.distinct('staffName', { staffName: { $ne: 'System' } });
        res.json({
            success: true,
            staff: staffDocs,
            distinctNames
        });
    } catch (err) {
        res.status(500).json({ success: false, message: err.message });
    }
});

// 4. GET /api/audit-logs/staff-timeline - Chronological Flow for Individual Staff
app.get('/api/audit-logs/staff-timeline', checkAuditLogAccess, async (req, res) => {
    try {
        const { staffName, username, staffId, date } = req.query;
        if (!staffName && !username && !staffId) {
            return res.status(400).json({ success: false, message: 'กรุณาระบุพนักงานที่ต้องการตรวจสอบไทม์ไลน์' });
        }

        const filter = {};
        if (staffId) filter.staffId = staffId;
        else if (username) filter.username = username;
        else if (staffName) filter.staffName = staffName;

        const targetDate = date ? new Date(date) : new Date();
        const start = new Date(targetDate.getFullYear(), targetDate.getMonth(), targetDate.getDate(), 0, 0, 0);
        const end = new Date(targetDate.getFullYear(), targetDate.getMonth(), targetDate.getDate(), 23, 59, 59, 999);
        filter.timestamp = { $gte: start, $lte: end };

        const timeline = await AuditLog.find(filter).sort({ timestamp: 1 }).lean();
        res.json({ success: true, timeline, date: start.toISOString().split('T')[0] });
    } catch (err) {
        res.status(500).json({ success: false, message: err.message });
    }
});

// 5. GET /api/audit-logs/:id - Single Log Detail & Diff Inspection
app.get('/api/audit-logs/detail/:id', checkAuditLogAccess, async (req, res) => {
    try {
        const log = await AuditLog.findById(req.params.id).lean();
        if (!log) {
            return res.status(404).json({ success: false, message: 'ไม่พบรายการ Audit Log นี้' });
        }
        res.json({ success: true, log });
    } catch (err) {
        res.status(500).json({ success: false, message: err.message });
    }
});

// 6. GET /api/audit-logs/export/excel - Filtered Export to Excel
app.get('/api/audit-logs/export/excel', checkAuditLogAccess, async (req, res) => {
    try {
        const filter = {};
        if (req.query.module && req.query.module !== 'ALL') filter.module = req.query.module;
        if (req.query.actionType && req.query.actionType !== 'ALL') filter.actionType = req.query.actionType;
        if (req.query.role && req.query.role !== 'ALL') filter.role = req.query.role;
        if (req.query.shop && req.query.shop !== 'ALL') filter.shopName = req.query.shop;
        if (req.query.staffName && req.query.staffName !== 'ALL') filter.staffName = req.query.staffName;
        if (req.query.startDate || req.query.endDate) {
            filter.timestamp = {};
            if (req.query.startDate) {
                const s = new Date(req.query.startDate);
                s.setHours(0, 0, 0, 0);
                filter.timestamp.$gte = s;
            }
            if (req.query.endDate) {
                const e = new Date(req.query.endDate);
                e.setHours(23, 59, 59, 999);
                filter.timestamp.$lte = e;
            }
        }
        if (req.query.search && req.query.search.trim()) {
            const regex = new RegExp(req.query.search.trim(), 'i');
            filter.$or = [
                { action: regex },
                { detail: regex },
                { staffName: regex },
                { username: regex },
                { targetId: regex }
            ];
        }

        const rows = await AuditLog.find(filter).sort({ timestamp: -1 }).limit(5000).lean();

        const workbook = new ExcelJS.Workbook();
        const ws = workbook.addWorksheet('Staff Audit Logs');

        ws.columns = [
            { header: 'วัน-เวลา', key: 'timestamp', width: 22 },
            { header: 'พนักงาน', key: 'staffName', width: 20 },
            { header: 'Username', key: 'username', width: 15 },
            { header: 'บทบาท (Role)', key: 'role', width: 15 },
            { header: 'สาขา (Shop)', key: 'shopName', width: 20 },
            { header: 'โมดูล (Module)', key: 'module', width: 18 },
            { header: 'ประเภทงาน (Action Type)', key: 'actionType', width: 20 },
            { header: 'รายการ (Action)', key: 'action', width: 25 },
            { header: 'เป้าหมาย (Target)', key: 'targetId', width: 20 },
            { header: 'รายละเอียด (Detail)', key: 'detail', width: 60 },
            { header: 'IP Address', key: 'ipAddress', width: 18 }
        ];

        ws.getRow(1).font = { bold: true, color: { argb: 'FFFFFFFF' } };
        ws.getRow(1).fill = {
            type: 'pattern',
            pattern: 'solid',
            fgColor: { argb: 'FF1E293B' }
        };

        for (const r of rows) {
            ws.addRow({
                timestamp: r.timestamp ? new Date(r.timestamp) : null,
                staffName: r.staffName || '-',
                username: r.username || '-',
                role: r.role || '-',
                shopName: r.shopName || '-',
                module: r.module || '-',
                actionType: r.actionType || '-',
                action: r.action || '-',
                targetId: r.targetId || '-',
                detail: r.detail || '-',
                ipAddress: r.ipAddress || '-'
            });
        }

        ws.getColumn('timestamp').numFmt = 'dd/mm/yyyy hh:mm:ss';

        res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
        res.setHeader('Content-Disposition', 'attachment; filename="Staff_Audit_Logs.xlsx"');
        await workbook.xlsx.write(res);
        res.end();
    } catch (err) {
        console.error('Export Audit Logs Error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// Legacy backward-compatible route
app.get('/api/logs', checkAdminRole, async (req, res) => {
    try {
        const logs = await AuditLog.find().sort({ timestamp: -1 }).limit(100).lean();
        res.json({ success: true, logs });
    } catch (err) {
        res.status(500).json({ success: false, message: err.message });
    }
});

// ═══════════════════════════════════════════════════════════════════
// EXECUTIVE DASHBOARD (Admin Only)
// ═══════════════════════════════════════════════════════════════════

async function buildExecutiveMemberMatch({ startDate, endDate, shop } = {}) {
    const memberMatch = {};

    if (startDate) {
        memberMatch.createdAt = { ...(memberMatch.createdAt || {}), $gte: new Date(startDate) };
    }
    if (endDate) {
        const end = new Date(endDate + 'T23:59:59.999Z');
        memberMatch.createdAt = { ...(memberMatch.createdAt || {}), $lte: end };
    }

    if (shop) {
        const shopStr = String(shop);
        const [warrantyMemberIds, shopStaffNames] = await Promise.all([
            Warranty.distinct('memberId', { shopName: shopStr, approvalStatus: { $ne: 'rejected' } }),
            Staff.distinct('staffName', { shopName: shopStr })
        ]);
        const validMemberIds = (warrantyMemberIds || []).filter(Boolean);
        const validStaffNames = (shopStaffNames || []).filter(Boolean);

        const orConditions = [];
        if (validMemberIds.length > 0) {
            orConditions.push({ memberId: { $in: validMemberIds } });
        }
        if (validStaffNames.length > 0) {
            orConditions.push({ createdBy: { $in: validStaffNames } });
        }

        if (orConditions.length > 0) {
            memberMatch.$or = orConditions;
        } else {
            memberMatch._id = null;
        }
    }

    return memberMatch;
}

app.get('/api/dashboard/stats', checkAdminRole, async (req, res) => {
    try {
        const { startDate, endDate, shop } = req.query || {};

        const warrantyMatch = { approvalStatus: { $ne: 'rejected' } };
        const claimMatch = {};

        if (shop) {
            warrantyMatch.shopName = String(shop);
            claimMatch.claimShopName = String(shop);
        }

        if (startDate) {
            warrantyMatch.createdAt = { ...(warrantyMatch.createdAt || {}), $gte: new Date(startDate) };
            claimMatch.claimDate = { ...(claimMatch.claimDate || {}), $gte: new Date(startDate) };
        }
        if (endDate) {
            const end = new Date(endDate + 'T23:59:59.999Z');
            warrantyMatch.createdAt = { ...(warrantyMatch.createdAt || {}), $lte: end };
            claimMatch.claimDate = { ...(claimMatch.claimDate || {}), $lte: end };
        }

        const memberMatch = await buildExecutiveMemberMatch({ startDate, endDate, shop });

        const now = new Date();
        const activeExposureMatch = {
            ...warrantyMatch,
            approvalStatus: { $in: ['approved', 'Approved_Paid', 'Approved_Unpaid'] },
            'warrantyDates.end': { $gte: now }
        };

        const [
            revenueAgg, claimCostAgg, activeAgg, overdueAgg, packagesAgg,
            claimStatusAgg, warrantyTrendAgg, claimTrendAgg, memberCountAgg, shopsSummaryAgg, staffSummaryAgg, productsSummaryAgg,
            activeExposureAgg
        ] = await Promise.all([
            Warranty.aggregate([
                { $match: warrantyMatch },
                {
                    $group: {
                        _id: null,
                        totalRevenue: { $sum: { $ifNull: ['$package.price', 0] } }
                    }
                },
                { $project: { _id: 0, totalRevenue: 1 } }
            ]),
            Claim.aggregate([
                { $match: claimMatch },
                { $unwind: { path: '$updates', preserveNullAndEmptyArrays: false } },
                { $match: { 'updates.cost': { $gt: 0 } } },
                { $match: { 'updates.title': { $ne: 'ลูกค้าตกลงรับเครื่องคืนและชำระเงินส่วนต่าง' } } },
                { $match: { $or: [{ 'updates.title': { $not: /\(เกินวงเงิน\)/ } }, { status: { $ne: 'ลูกค้าสละสิทธิ์เครื่อง' } }] } },
                {
                    $addFields: {
                        __paidAmount: {
                            $reduce: {
                                input: { $ifNull: ['$updates.payments', []] },
                                initialValue: 0,
                                in: { $add: ['$$value', { $ifNull: ['$$this.amount', 0] }] }
                            }
                        }
                    }
                },
                { $match: { __paidAmount: { $gt: 0 } } },
                {
                    $group: {
                        _id: null,
                        totalClaimCost: { $sum: '$__paidAmount' }
                    }
                },
                { $project: { _id: 0, totalClaimCost: 1 } }
            ]),
            Warranty.aggregate([
                {
                    $match: {
                        ...warrantyMatch,
                        'warrantyDates.end': { $gte: now }
                    }
                },
                { $count: 'activeWarranties' }
            ]),
            Claim.aggregate([
                {
                    $match: {
                        ...claimMatch,
                        status: 'รอเคลม'
                    }
                },
                {
                    $addFields: {
                        lastUpdateDate: {
                            $let: {
                                vars: { lastUpdate: { $arrayElemAt: ['$updates', -1] } },
                                in: {
                                    $ifNull: ['$$lastUpdate.date', { $ifNull: ['$claimDate', '$createdAt'] }]
                                }
                            }
                        }
                    }
                },
                {
                    $addFields: {
                        daysSinceUpdate: {
                            $floor: {
                                $divide: [{ $subtract: ['$$NOW', '$lastUpdateDate'] }, 86400000]
                            }
                        }
                    }
                },
                { $match: { daysSinceUpdate: { $gte: 5 } } },
                { $count: 'overdueClaims' }
            ]),
            Warranty.aggregate([
                { $match: warrantyMatch },
                {
                    $group: {
                        _id: { $ifNull: ['$package.plan', 'ไม่ระบุแพ็กเกจ'] },
                        count: { $sum: 1 }
                    }
                },
                { $project: { _id: 0, plan: '$_id', count: 1 } },
                { $sort: { count: -1, plan: 1 } }
            ]),
            Claim.aggregate([
                { $match: claimMatch },
                { $group: { _id: { $ifNull: ['$status', 'ไม่ระบุสถานะ'] }, count: { $sum: 1 } } },
                { $project: { _id: 0, status: '$_id', count: 1 } },
                { $sort: { count: -1, status: 1 } }
            ]),
            Warranty.aggregate([
                { $match: warrantyMatch },
                {
                    $group: {
                        _id: {
                            year: { $year: '$createdAt' },
                            month: { $month: '$createdAt' }
                        },
                        revenue: { $sum: { $ifNull: ['$package.price', 0] } }
                    }
                },
                {
                    $project: {
                        _id: 0,
                        year: '$_id.year',
                        month: '$_id.month',
                        revenue: 1
                    }
                },
                { $sort: { year: 1, month: 1 } }
            ]),
            Claim.aggregate([
                { $match: claimMatch },
                { $unwind: { path: '$updates', preserveNullAndEmptyArrays: false } },
                { $match: { 'updates.cost': { $gt: 0 } } },
                { $match: { 'updates.title': { $ne: 'ลูกค้าตกลงรับเครื่องคืนและชำระเงินส่วนต่าง' } } },
                { $match: { $or: [{ 'updates.title': { $not: /\(เกินวงเงิน\)/ } }, { status: { $ne: 'ลูกค้าสละสิทธิ์เครื่อง' } }] } },
                {
                    $addFields: {
                        __paidAmount: {
                            $reduce: {
                                input: { $ifNull: ['$updates.payments', []] },
                                initialValue: 0,
                                in: { $add: ['$$value', { $ifNull: ['$$this.amount', 0] }] }
                            }
                        },
                        __trendDate: { $ifNull: ['$updates.date', '$claimDate'] }
                    }
                },
                { $match: { __paidAmount: { $gt: 0 } } },
                {
                    $group: {
                        _id: {
                            year: { $year: '$__trendDate' },
                            month: { $month: '$__trendDate' }
                        },
                        claimCost: { $sum: '$__paidAmount' }
                    }
                },
                {
                    $project: {
                        _id: 0,
                        year: '$_id.year',
                        month: '$_id.month',
                        claimCost: 1
                    }
                },
                { $sort: { year: 1, month: 1 } }
            ]),
            Member.aggregate([
                { $match: memberMatch },
                { $count: 'count' }
            ]),
            Warranty.aggregate([
                { $match: warrantyMatch },
                {
                    $group: {
                        _id: { $ifNull: ['$shopName', 'ไม่ระบุร้านค้า'] },
                        contracts: { $sum: 1 },
                        revenue: { $sum: { $ifNull: ['$package.price', 0] } }
                    }
                },
                { $project: { _id: 0, shopName: '$_id', contracts: 1, revenue: 1 } },
                { $sort: { revenue: -1 } }
            ]),
            Warranty.aggregate([
                { $match: warrantyMatch },
                {
                    $group: {
                        _id: { $ifNull: ['$staffName', 'ไม่ระบุพนักงาน'] },
                        contracts: { $sum: 1 },
                        revenue: { $sum: { $ifNull: ['$package.price', 0] } }
                    }
                },
                { $project: { _id: 0, staffName: '$_id', contracts: 1, revenue: 1 } },
                { $sort: { revenue: -1 } }
            ]),
            Warranty.aggregate([
                { $match: warrantyMatch },
                {
                    $group: {
                        _id: { $ifNull: ['$device.model', 'ไม่ระบุรุ่น'] },
                        contracts: { $sum: 1 },
                        revenue: { $sum: { $ifNull: ['$package.price', 0] } }
                    }
                },
                { $project: { _id: 0, deviceModel: '$_id', contracts: 1, revenue: 1 } },
                { $sort: { revenue: -1 } }
            ]),
            Warranty.aggregate([
                { $match: activeExposureMatch },
                {
                    $project: {
                        maxLimit: { $floor: { $multiply: [{ $ifNull: ['$devicePrice', 0] }, 0.70] } },
                        usedCoverage: { $ifNull: ['$usedCoverage', 0] }
                    }
                },
                {
                    $project: {
                        remainingLimit: { $max: [0, { $subtract: ['$maxLimit', '$usedCoverage'] }] }
                    }
                },
                {
                    $group: {
                        _id: null,
                        totalActiveExposure: { $sum: '$remainingLimit' }
                    }
                }
            ])
        ]);

        const dashboardShops = await Shop.find(shop ? { shopName: String(shop) } : {})
            .select('shopName -_id').lean();
        const shopsSummaryMap = new Map(
            (Array.isArray(shopsSummaryAgg) ? shopsSummaryAgg : []).map(row => [row.shopName, row])
        );
        dashboardShops.forEach(({ shopName }) => {
            if (shopName && !shopsSummaryMap.has(shopName)) {
                shopsSummaryMap.set(shopName, { shopName, contracts: 0, revenue: 0 });
            }
        });
        const shopsSummary = Array.from(shopsSummaryMap.values())
            .sort((a, b) => b.revenue - a.revenue || String(a.shopName).localeCompare(String(b.shopName), 'th'));

        const totalRevenue = Number(revenueAgg?.[0]?.totalRevenue || 0);
        let totalClaimCost = Number(claimCostAgg?.[0]?.totalClaimCost || 0);

        // Include refunds in total claim cost
        const refundMatch = { actionType: 'คืนเงินชดเชยสละสิทธิ์เครื่อง' };
        if (startDate) {
            refundMatch.transactionDate = { ...(refundMatch.transactionDate || {}), $gte: new Date(startDate) };
        }
        if (endDate) {
            refundMatch.transactionDate = { ...(refundMatch.transactionDate || {}), $lte: new Date(endDate + 'T23:59:59.999Z') };
        }
        const refundTx = await FinanceTransaction.aggregate([
            { $match: refundMatch },
            {
                $addFields: {
                    __paidAmount: {
                        $reduce: {
                            input: { $ifNull: ['$expensePayments', []] },
                            initialValue: 0,
                            in: { $add: ['$$value', { $ifNull: ['$$this.amount', 0] }] }
                        }
                    }
                }
            },
            { $match: { __paidAmount: { $gt: 0 } } },
            { $group: { _id: null, totalRefund: { $sum: '$__paidAmount' } } }
        ]);
        if (refundTx && refundTx.length > 0) {
            totalClaimCost += Math.abs(refundTx[0].totalRefund);
        }
        const activeWarranties = Number(activeAgg?.[0]?.activeWarranties || 0);
        const overdueClaims = Number(overdueAgg?.[0]?.overdueClaims || 0);
        const totalActiveExposure = Number(activeExposureAgg?.[0]?.totalActiveExposure || 0);

        const trendMap = new Map();
        (Array.isArray(warrantyTrendAgg) ? warrantyTrendAgg : []).forEach(r => {
            const key = `${r.year}-${String(r.month).padStart(2, '0')}`;
            trendMap.set(key, { month: key, revenue: Number(r.revenue || 0), claimCost: 0 });
        });
        (Array.isArray(claimTrendAgg) ? claimTrendAgg : []).forEach(r => {
            const key = `${r.year}-${String(r.month).padStart(2, '0')}`;
            const existing = trendMap.get(key) || { month: key, revenue: 0, claimCost: 0 };
            existing.claimCost = Number(r.claimCost || 0);
            trendMap.set(key, existing);
        });
        const trend = Array.from(trendMap.values()).sort((a, b) => a.month.localeCompare(b.month));

        const totalMembers = Number(memberCountAgg?.[0]?.count || 0);

        return res.json({
            success: true,
            kpi: { totalRevenue, totalClaimCost, activeWarranties, overdueClaims, totalMembers, totalActiveExposure },
            charts: {
                trend,
                packages: Array.isArray(packagesAgg) ? packagesAgg : [],
                claimStatus: Array.isArray(claimStatusAgg) ? claimStatusAgg : []
            },
            shopsSummary,
            staffSummary: Array.isArray(staffSummaryAgg) ? staffSummaryAgg : [],
            productsSummary: Array.isArray(productsSummaryAgg) ? productsSummaryAgg : []
        });
    } catch (err) {
        return res.status(500).json({ success: false, message: err.message });
    }
});

// ═══════════════════════════════════════════════════════════════════
// GET /api/dashboard/export/excel (Admin Only)
// ═══════════════════════════════════════════════════════════════════
app.get('/api/dashboard/export/excel', checkAdminRole, async (req, res) => {
    try {
        const { startDate, endDate, shop } = req.query || {};

        const warrantyMatch = { approvalStatus: { $ne: 'rejected' } };
        const claimMatch = {};

        if (shop) {
            warrantyMatch.shopName = String(shop);
            claimMatch.claimShopName = String(shop);
        }

        if (startDate) {
            warrantyMatch.createdAt = { ...(warrantyMatch.createdAt || {}), $gte: new Date(startDate) };
            claimMatch.claimDate = { ...(claimMatch.claimDate || {}), $gte: new Date(startDate) };
        }
        if (endDate) {
            const end = new Date(endDate + 'T23:59:59.999Z');
            warrantyMatch.createdAt = { ...(warrantyMatch.createdAt || {}), $lte: end };
            claimMatch.claimDate = { ...(claimMatch.claimDate || {}), $lte: end };
        }

        const memberMatch = await buildExecutiveMemberMatch({ startDate, endDate, shop });

        const now = new Date();
        const activeExposureMatch = {
            ...warrantyMatch,
            approvalStatus: { $in: ['approved', 'Approved_Paid', 'Approved_Unpaid'] },
            'warrantyDates.end': { $gte: now }
        };
        const expiredMatch = {
            ...warrantyMatch,
            approvalStatus: { $in: ['approved', 'Approved_Paid', 'Approved_Unpaid'] },
            'warrantyDates.end': { $lt: now }
        };
        const rejectedMatch = { approvalStatus: 'rejected' };
        if (shop) rejectedMatch.shopName = String(shop);
        if (startDate) rejectedMatch.createdAt = { ...(rejectedMatch.createdAt || {}), $gte: new Date(startDate) };
        if (endDate) {
            const end = new Date(endDate + 'T23:59:59.999Z');
            rejectedMatch.createdAt = { ...(rejectedMatch.createdAt || {}), $lte: end };
        }

        const [
            revenueAgg, claimCostAgg, activeAgg, overdueAgg, packagesAgg,
            claimStatusAgg, warrantyTrendAgg, claimTrendAgg, memberCountAgg, shopsSummaryAgg, staffSummaryAgg, productsSummaryAgg,
            activeExposureAgg, expiredCount, rejectedCount
        ] = await Promise.all([
            Warranty.aggregate([
                { $match: warrantyMatch },
                {
                    $group: {
                        _id: null,
                        totalRevenue: { $sum: { $ifNull: ['$package.price', 0] } }
                    }
                },
                { $project: { _id: 0, totalRevenue: 1 } }
            ]),
            Claim.aggregate([
                { $match: claimMatch },
                { $unwind: { path: '$updates', preserveNullAndEmptyArrays: false } },
                { $match: { 'updates.cost': { $gt: 0 } } },
                { $match: { 'updates.title': { $ne: 'ลูกค้าตกลงรับเครื่องคืนและชำระเงินส่วนต่าง' } } },
                { $match: { $or: [{ 'updates.title': { $not: /\(เกินวงเงิน\)/ } }, { status: { $ne: 'ลูกค้าสละสิทธิ์เครื่อง' } }] } },
                {
                    $addFields: {
                        __paidAmount: {
                            $reduce: {
                                input: { $ifNull: ['$updates.payments', []] },
                                initialValue: 0,
                                in: { $add: ['$$value', { $ifNull: ['$$this.amount', 0] }] }
                            }
                        }
                    }
                },
                { $match: { __paidAmount: { $gt: 0 } } },
                {
                    $group: {
                        _id: null,
                        totalClaimCost: { $sum: '$__paidAmount' }
                    }
                },
                { $project: { _id: 0, totalClaimCost: 1 } }
            ]),
            Warranty.aggregate([
                {
                    $match: {
                        ...warrantyMatch,
                        'warrantyDates.end': { $gte: now }
                    }
                },
                { $count: 'activeWarranties' }
            ]),
            Claim.aggregate([
                {
                    $match: {
                        ...claimMatch,
                        status: 'รอเคลม'
                    }
                },
                {
                    $addFields: {
                        lastUpdateDate: {
                            $let: {
                                vars: { lastUpdate: { $arrayElemAt: ['$updates', -1] } },
                                in: {
                                    $ifNull: ['$$lastUpdate.date', { $ifNull: ['$claimDate', '$createdAt'] }]
                                }
                            }
                        }
                    }
                },
                {
                    $addFields: {
                        daysSinceUpdate: {
                            $floor: {
                                $divide: [{ $subtract: ['$$NOW', '$lastUpdateDate'] }, 86400000]
                            }
                        }
                    }
                },
                { $match: { daysSinceUpdate: { $gte: 5 } } },
                { $count: 'overdueClaims' }
            ]),
            Warranty.aggregate([
                { $match: warrantyMatch },
                {
                    $group: {
                        _id: {
                            plan: { $ifNull: ['$package.plan', 'ไม่ระบุแพ็กเกจ'] },
                            price: { $ifNull: ['$package.price', 0] }
                        },
                        count: { $sum: 1 },
                        revenue: { $sum: { $ifNull: ['$package.price', 0] } }
                    }
                },
                {
                    $project: {
                        _id: 0,
                        plan: '$_id.plan',
                        price: '$_id.price',
                        count: 1,
                        revenue: 1
                    }
                },
                { $sort: { count: -1, revenue: -1 } }
            ]),
            Claim.aggregate([
                { $match: claimMatch },
                { $group: { _id: { $ifNull: ['$status', 'ไม่ระบุสถานะ'] }, count: { $sum: 1 } } },
                { $project: { _id: 0, status: '$_id', count: 1 } },
                { $sort: { count: -1, status: 1 } }
            ]),
            Warranty.aggregate([
                { $match: warrantyMatch },
                {
                    $group: {
                        _id: {
                            year: { $year: '$createdAt' },
                            month: { $month: '$createdAt' }
                        },
                        revenue: { $sum: { $ifNull: ['$package.price', 0] } }
                    }
                },
                {
                    $project: {
                        _id: 0,
                        year: '$_id.year',
                        month: '$_id.month',
                        revenue: 1
                    }
                },
                { $sort: { year: 1, month: 1 } }
            ]),
            Claim.aggregate([
                { $match: claimMatch },
                { $unwind: { path: '$updates', preserveNullAndEmptyArrays: false } },
                { $match: { 'updates.cost': { $gt: 0 } } },
                { $match: { 'updates.title': { $ne: 'ลูกค้าตกลงรับเครื่องคืนและชำระเงินส่วนต่าง' } } },
                { $match: { $or: [{ 'updates.title': { $not: /\(เกินวงเงิน\)/ } }, { status: { $ne: 'ลูกค้าสละสิทธิ์เครื่อง' } }] } },
                {
                    $addFields: {
                        __paidAmount: {
                            $reduce: {
                                input: { $ifNull: ['$updates.payments', []] },
                                initialValue: 0,
                                in: { $add: ['$$value', { $ifNull: ['$$this.amount', 0] }] }
                            }
                        },
                        __trendDate: { $ifNull: ['$updates.date', '$claimDate'] }
                    }
                },
                { $match: { __paidAmount: { $gt: 0 } } },
                {
                    $group: {
                        _id: {
                            year: { $year: '$__trendDate' },
                            month: { $month: '$__trendDate' }
                        },
                        claimCost: { $sum: '$__paidAmount' }
                    }
                },
                {
                    $project: {
                        _id: 0,
                        year: '$_id.year',
                        month: '$_id.month',
                        claimCost: 1
                    }
                },
                { $sort: { year: 1, month: 1 } }
            ]),
            Member.aggregate([
                { $match: memberMatch },
                { $count: 'count' }
            ]),
            Warranty.aggregate([
                { $match: warrantyMatch },
                {
                    $group: {
                        _id: { $ifNull: ['$shopName', 'ไม่ระบุร้านค้า'] },
                        contracts: { $sum: 1 },
                        revenue: { $sum: { $ifNull: ['$package.price', 0] } }
                    }
                },
                { $project: { _id: 0, shopName: '$_id', contracts: 1, revenue: 1 } },
                { $sort: { revenue: -1 } }
            ]),
            Warranty.aggregate([
                { $match: warrantyMatch },
                {
                    $group: {
                        _id: { $ifNull: ['$staffName', 'ไม่ระบุพนักงาน'] },
                        contracts: { $sum: 1 },
                        revenue: { $sum: { $ifNull: ['$package.price', 0] } }
                    }
                },
                { $project: { _id: 0, staffName: '$_id', contracts: 1, revenue: 1 } },
                { $sort: { revenue: -1 } }
            ]),
            Warranty.aggregate([
                { $match: warrantyMatch },
                {
                    $group: {
                        _id: { $ifNull: ['$device.model', 'ไม่ระบุรุ่น'] },
                        contracts: { $sum: 1 },
                        revenue: { $sum: { $ifNull: ['$package.price', 0] } }
                    }
                },
                { $project: { _id: 0, deviceModel: '$_id', contracts: 1, revenue: 1 } },
                { $sort: { revenue: -1 } }
            ]),
            Warranty.aggregate([
                { $match: activeExposureMatch },
                {
                    $project: {
                        maxLimit: { $floor: { $multiply: [{ $ifNull: ['$devicePrice', 0] }, 0.70] } },
                        usedCoverage: { $ifNull: ['$usedCoverage', 0] }
                    }
                },
                {
                    $project: {
                        remainingLimit: { $max: [0, { $subtract: ['$maxLimit', '$usedCoverage'] }] }
                    }
                },
                {
                    $group: {
                        _id: null,
                        totalActiveExposure: { $sum: '$remainingLimit' }
                    }
                }
            ]),
            Warranty.countDocuments(expiredMatch),
            Warranty.countDocuments(rejectedMatch)
        ]);

        const totalRevenue = Number(revenueAgg?.[0]?.totalRevenue || 0);
        let totalClaimCost = Number(claimCostAgg?.[0]?.totalClaimCost || 0);

        // Include refunds in total claim cost
        const refundMatch = { actionType: 'คืนเงินชดเชยสละสิทธิ์เครื่อง' };
        if (startDate) {
            refundMatch.transactionDate = { ...(refundMatch.transactionDate || {}), $gte: new Date(startDate) };
        }
        if (endDate) {
            refundMatch.transactionDate = { ...(refundMatch.transactionDate || {}), $lte: new Date(endDate + 'T23:59:59.999Z') };
        }
        const refundTx = await FinanceTransaction.aggregate([
            { $match: refundMatch },
            {
                $addFields: {
                    __paidAmount: {
                        $reduce: {
                            input: { $ifNull: ['$expensePayments', []] },
                            initialValue: 0,
                            in: { $add: ['$$value', { $ifNull: ['$$this.amount', 0] }] }
                        }
                    }
                }
            },
            { $match: { __paidAmount: { $gt: 0 } } },
            { $group: { _id: null, totalRefund: { $sum: '$__paidAmount' } } }
        ]);
        if (refundTx && refundTx.length > 0) {
            totalClaimCost += Math.abs(refundTx[0].totalRefund);
        }
        const activeWarranties = Number(activeAgg?.[0]?.activeWarranties || 0);
        const overdueClaims = Number(overdueAgg?.[0]?.overdueClaims || 0);
        const totalActiveExposure = Number(activeExposureAgg?.[0]?.totalActiveExposure || 0);
        const totalMembers = Number(memberCountAgg?.[0]?.count || 0);

        // Calculate Finance details in-memory
        const warranties = await Warranty.find(warrantyMatch).lean();

        let totalPaid = 0;
        let totalUnpaid = 0;

        let fullCount = 0;
        let fullAmount = 0;
        let totalPaidForFull = 0;
        let totalUnpaidForFull = 0;

        let instCount = 0;
        let instPaid = 0;
        let instUnpaid = 0;

        let financeCount = 0;
        let financeTotal = 0;
        let totalPaidForFinance = 0;
        let totalUnpaidForFinance = 0;
        const financeMap = new Map();

        (warranties || []).forEach(w => {
            const method = String(w.payment?.method || '').toLowerCase();
            const packagePrice = Number(w.package?.price || 0);

            if (method === 'full payment') {
                fullCount++;
                fullAmount += packagePrice;
                const isPaid = String(w.payment?.status || '').toLowerCase() === 'paid';
                if (isPaid) {
                    totalPaidForFull += packagePrice;
                    totalPaid += packagePrice;
                } else {
                    totalUnpaidForFull += packagePrice;
                    totalUnpaid += packagePrice;
                }
            } else if (method === 'installment') {
                instCount++;
                let wPaid = 0;
                let wUnpaid = 0;
                (w.payment?.schedule || []).forEach(s => {
                    const amt = Number(s.amount || 0);
                    if (s.status === 'Paid') {
                        wPaid += amt;
                    } else {
                        wUnpaid += amt;
                    }
                });
                instPaid += wPaid;
                instUnpaid += wUnpaid;
                totalPaid += wPaid;
                totalUnpaid += wUnpaid;
            } else if (method === 'finance') {
                financeCount++;
                financeTotal += packagePrice;
                const provider = String(w.financeDetails?.provider || 'ไม่ระบุไฟแนนซ์');
                const existing = financeMap.get(provider) || { count: 0, amount: 0 };
                existing.count++;
                existing.amount += packagePrice;
                financeMap.set(provider, existing);

                const isPaid = String(w.payment?.status || '').toLowerCase() === 'paid';
                if (isPaid) {
                    totalPaidForFinance += packagePrice;
                    totalPaid += packagePrice;
                } else {
                    totalUnpaidForFinance += packagePrice;
                    totalUnpaid += packagePrice;
                }
            }
        });

        // Build ExcelJS Workbook
        const workbook = new ExcelJS.Workbook();

        // Sheet 1: สรุปภาพรวม (Summary)
        const wsSummary = workbook.addWorksheet('สรุปภาพรวม');
        wsSummary.columns = [
            { header: 'ตัวชี้วัด (KPI)', key: 'kpi', width: 35 },
            { header: 'จำนวน / มูลค่า', key: 'value', width: 22 }
        ];

        wsSummary.addRow({ kpi: 'ยอดขายรวม (บาท)', value: totalRevenue });
        wsSummary.addRow({ kpi: 'ต้นทุนเคลมรวม (บาท)', value: totalClaimCost });
        wsSummary.addRow({ kpi: 'กรมธรรม์ใช้งานอยู่ (สัญญา)', value: activeWarranties });
        wsSummary.addRow({ kpi: 'งานซ่อมล่าช้า (งาน)', value: overdueClaims });
        wsSummary.addRow({ kpi: 'จำนวนสมาชิกรวม (ราย)', value: totalMembers });
        wsSummary.addRow({ kpi: 'มูลค่าที่คุ้มครองอยู่ทั้งหมด (บาท)', value: totalActiveExposure });
        wsSummary.addRow({ kpi: 'แพ็กเกจที่หมดอายุ (สัญญา)', value: Number(expiredCount || 0) });
        wsSummary.addRow({ kpi: 'แพ็กเกจที่ไม่อนุมัติ (สัญญา)', value: Number(rejectedCount || 0) });

        // Apply number format to values in Summary sheet
        wsSummary.eachRow((row, rowNumber) => {
            if (rowNumber > 1) {
                const cell = row.getCell(2);
                cell.numFmt = '#,##0';
            }
        });

        // Sheet 2: ยอดขายรายร้านค้า (Sales by Shop)
        const wsShops = workbook.addWorksheet('ยอดขายรายร้านค้า');
        wsShops.columns = [
            { header: 'ชื่อร้านค้า / สาขา', key: 'shopName', width: 35 },
            { header: 'จำนวนสัญญาที่เปิด', key: 'contracts', width: 22 },
            { header: 'ยอดขายรวม (บาท)', key: 'revenue', width: 22 }
        ];
        (shopsSummaryAgg || []).forEach(item => {
            wsShops.addRow({
                shopName: item.shopName,
                contracts: Number(item.contracts || 0),
                revenue: Number(item.revenue || 0)
            });
        });
        wsShops.eachRow((row, rowNumber) => {
            if (rowNumber > 1) {
                row.getCell(2).numFmt = '#,##0';
                row.getCell(3).numFmt = '#,##0';
            }
        });

        // Sheet 3: ยอดขายรายพนักงาน (Sales by Staff)
        const wsStaff = workbook.addWorksheet('ยอดขายรายพนักงาน');
        wsStaff.columns = [
            { header: 'ชื่อพนักงาน', key: 'staffName', width: 35 },
            { header: 'จำนวนสัญญาที่เปิด', key: 'contracts', width: 22 },
            { header: 'ยอดขายรวม (บาท)', key: 'revenue', width: 22 }
        ];
        (staffSummaryAgg || []).forEach(item => {
            wsStaff.addRow({
                staffName: item.staffName,
                contracts: Number(item.contracts || 0),
                revenue: Number(item.revenue || 0)
            });
        });
        wsStaff.eachRow((row, rowNumber) => {
            if (rowNumber > 1) {
                row.getCell(2).numFmt = '#,##0';
                row.getCell(3).numFmt = '#,##0';
            }
        });

        // Sheet 4: ยอดขายรายรุ่นสินค้า (Sales by Product)
        const wsProducts = workbook.addWorksheet('ยอดขายรายรุ่นสินค้า');
        wsProducts.columns = [
            { header: 'รุ่นสินค้า / อุปกรณ์', key: 'deviceModel', width: 35 },
            { header: 'จำนวนสัญญาที่เปิด', key: 'contracts', width: 22 },
            { header: 'ยอดขายรวม (บาท)', key: 'revenue', width: 22 }
        ];
        (productsSummaryAgg || []).forEach(item => {
            wsProducts.addRow({
                deviceModel: item.deviceModel,
                contracts: Number(item.contracts || 0),
                revenue: Number(item.revenue || 0)
            });
        });
        wsProducts.eachRow((row, rowNumber) => {
            if (rowNumber > 1) {
                row.getCell(2).numFmt = '#,##0';
                row.getCell(3).numFmt = '#,##0';
            }
        });

        // Sheet 5: แพ็คเกจขายดี (Best Selling Packages)
        const wsPackages = workbook.addWorksheet('แพ็คเกจขายดี');
        wsPackages.columns = [
            { header: 'ชื่อแพ็กเกจ', key: 'plan', width: 35 },
            { header: 'ราคาแพ็กเกจ (บาท)', key: 'price', width: 22 },
            { header: 'จำนวนสัญญาที่เปิด', key: 'contracts', width: 22 },
            { header: 'ยอดขายรวม (บาท)', key: 'revenue', width: 22 }
        ];
        (packagesAgg || []).forEach(item => {
            wsPackages.addRow({
                plan: item.plan,
                price: Number(item.price || 0),
                contracts: Number(item.count || 0),
                revenue: Number(item.revenue || 0)
            });
        });
        wsPackages.eachRow((row, rowNumber) => {
            if (rowNumber > 1) {
                row.getCell(2).numFmt = '#,##0';
                row.getCell(3).numFmt = '#,##0';
                row.getCell(4).numFmt = '#,##0';
            }
        });

        // Sheet 6: การเงิน (Finance)
        const wsFinance = workbook.addWorksheet('การเงิน');
        
        wsFinance.addRow([' easy.care - รายงานสรุปรายละเอียดการเงิน']);
        wsFinance.addRow([`ช่วงเวลา: ${startDate || 'ทั้งหมด'} ถึง ${endDate || 'ทั้งหมด'} | ร้านค้า: ${shop || 'ทั้งหมด'}`]);
        wsFinance.addRow([]);

        wsFinance.addRow(['สรุปภาพรวมการเงิน (Financial Overview)']);
        wsFinance.addRow(['ยอดเงินที่ลูกค้าจ่ายแล้วทั้งหมด (บาท)', totalPaid]);
        wsFinance.addRow(['ยอดเงินคงค้างที่ลูกค้ายังไม่จ่าย (บาท)', totalUnpaid]);
        wsFinance.addRow([]);

        wsFinance.addRow(['รายละเอียดจำแนกตามวิธีการชำระเงิน (Payment Breakdown)']);
        
        const breakdownHeaderRow = wsFinance.addRow([
            'วิธีการชำระเงิน',
            'จำนวนสัญญา (รายการ)',
            'ได้รับเงินจริงแล้ว (บาท)',
            'ยอดคงค้าง (บาท)',
            'ยอดรวมสุทธิ (บาท)'
        ]);

        wsFinance.addRow([
            'ชำระเต็มจำนวน (Full Payment)',
            fullCount,
            totalPaidForFull,
            totalUnpaidForFull,
            fullAmount
        ]);

        wsFinance.addRow([
            'ชำระด้วยการแบ่งจ่าย (Installment)',
            instCount,
            instPaid,
            instUnpaid,
            instPaid + instUnpaid
        ]);

        wsFinance.addRow([
            'ชำระแบบจัดไฟแนนซ์ (Finance)',
            financeCount,
            totalPaidForFinance,
            totalUnpaidForFinance,
            financeTotal
        ]);

        wsFinance.addRow([]);

        wsFinance.addRow(['รายละเอียดการจัดไฟแนนซ์แยกตามสถาบัน (Finance Providers)']);
        const financeHeaderRow = wsFinance.addRow([
            'สถาบันการเงิน / ไฟแนนซ์',
            'จำนวนสัญญา (รายการ)',
            'ยอดเงินจัดไฟแนนซ์รวม (บาท)'
        ]);

        financeMap.forEach((val, key) => {
            wsFinance.addRow([
                key,
                val.count,
                val.amount
            ]);
        });

        wsFinance.mergeCells('A1:E1');
        wsFinance.mergeCells('A2:E2');

        wsFinance.getCell('A1').font = { bold: true, size: 14, color: { argb: 'FF0D9488' } };
        wsFinance.getCell('A2').font = { italic: true, size: 10, color: { argb: 'FF64748B' } };
        
        wsFinance.getCell('A4').font = { bold: true, size: 11 };
        wsFinance.getCell('A8').font = { bold: true, size: 11 };
        wsFinance.getCell('A14').font = { bold: true, size: 11 };

        [breakdownHeaderRow, financeHeaderRow].forEach(row => {
            row.eachCell(cell => {
                cell.font = { bold: true, color: { argb: 'FFFFFFFF' } };
                cell.fill = {
                    type: 'pattern',
                    pattern: 'solid',
                    fgColor: { argb: 'FF0D9488' }
                };
            });
        });

        wsFinance.getColumn(1).width = 38;
        wsFinance.getColumn(2).width = 25;
        wsFinance.getColumn(3).width = 25;
        wsFinance.getColumn(4).width = 25;
        wsFinance.getColumn(5).width = 25;

        wsFinance.eachRow((row, rowNumber) => {
            if (rowNumber === 5 || rowNumber === 6) {
                row.getCell(2).numFmt = '#,##0';
                row.getCell(2).font = { bold: true };
            }
            if (rowNumber >= 10 && rowNumber <= 12) {
                row.getCell(2).numFmt = '#,##0';
                row.getCell(3).numFmt = '#,##0';
                row.getCell(4).numFmt = '#,##0';
                row.getCell(5).numFmt = '#,##0';
            }
            if (rowNumber >= 16 && rowNumber <= 15 + financeMap.size) {
                row.getCell(2).numFmt = '#,##0';
                row.getCell(3).numFmt = '#,##0';
            }
        });

        // Header Styling for all sheets
        [wsSummary, wsShops, wsStaff, wsProducts, wsPackages].forEach(ws => {
            ws.getRow(1).font = { bold: true, color: { argb: 'FFFFFFFF' } };
            ws.getRow(1).fill = {
                type: 'pattern',
                pattern: 'solid',
                fgColor: { argb: 'FF0D9488' } // Teal background
            };
        });

        res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
        res.setHeader('Content-Disposition', `attachment; filename=ExecutiveDashboardSummary_${Date.now()}.xlsx`);
        await workbook.xlsx.write(res);
        res.end();
    } catch (err) {
        console.error('Export Executive Dashboard Excel error:', err);
        return res.status(500).json({ success: false, message: err.message });
    }
});

// ═══════════════════════════════════════════════════════════════════
// EXECUTIVE REPORT MODAL API (Admin Only)
// ═══════════════════════════════════════════════════════════════════

app.get('/api/dashboard/executive/report', checkAdminRole, async (req, res) => {
    try {
        const { type, startDate, endDate, shop } = req.query || {};

        const warrantyMatch = {};
        const claimMatch = {};

        if (shop) {
            warrantyMatch.shopName = String(shop);
            claimMatch.claimShopName = String(shop);
        }

        if (startDate) {
            warrantyMatch.createdAt = { ...(warrantyMatch.createdAt || {}), $gte: new Date(startDate) };
            claimMatch.claimDate = { ...(claimMatch.claimDate || {}), $gte: new Date(startDate) };
        }
        if (endDate) {
            const end = new Date(endDate + 'T23:59:59.999Z');
            warrantyMatch.createdAt = { ...(warrantyMatch.createdAt || {}), $lte: end };
            claimMatch.claimDate = { ...(claimMatch.claimDate || {}), $lte: end };
        }

        const now = new Date();
        let items = [];

        if (type === 'revenue') {
            items = await Warranty.find({ ...warrantyMatch, 'package.price': { $gt: 0 } })
                .select('policyNumber customer.firstName customer.lastName package.price createdAt package.plan')
                .sort({ createdAt: -1 })
                .lean();

        } else if (type === 'claimCost') {
            const rawClaims = await Claim.aggregate([
                { $match: claimMatch },
                { $unwind: { path: '$updates', preserveNullAndEmptyArrays: false } },
                { $match: { 'updates.cost': { $gt: 0 } } },
                { $match: { 'updates.title': { $ne: 'ลูกค้าตกลงรับเครื่องคืนและชำระเงินส่วนต่าง' } } },
                { $match: { $or: [{ 'updates.title': { $not: /\(เกินวงเงิน\)/ } }, { status: { $ne: 'ลูกค้าสละสิทธิ์เครื่อง' } }] } },
                {
                    $addFields: {
                        __paidAmount: {
                            $reduce: {
                                input: { $ifNull: ['$updates.payments', []] },
                                initialValue: 0,
                                in: { $add: ['$$value', { $ifNull: ['$$this.amount', 0] }] }
                            }
                        }
                    }
                },
                { $match: { __paidAmount: { $gt: 0 } } },
                {
                    $group: {
                        _id: '$_id',
                        claimId: { $first: '$claimId' },
                        customerName: { $first: '$customerName' },
                        deviceModel: { $first: '$deviceModel' },
                        claimDate: { $first: '$claimDate' },
                        totalCost: { $sum: '$__paidAmount' }
                    }
                }
            ]);

            const refundMatch = { actionType: 'คืนเงินชดเชยสละสิทธิ์เครื่อง' };
            if (startDate) {
                refundMatch.transactionDate = { ...(refundMatch.transactionDate || {}), $gte: new Date(startDate) };
            }
            if (endDate) {
                refundMatch.transactionDate = { ...(refundMatch.transactionDate || {}), $lte: new Date(endDate + 'T23:59:59.999Z') };
            }
            const refundTx = await FinanceTransaction.find(refundMatch).lean();
            const formattedRefunds = refundTx.map(tx => {
                const paidAmt = (Array.isArray(tx.expensePayments) ? tx.expensePayments : []).reduce((s, p) => s + Number((p && p.amount) || 0), 0);
                if (paidAmt <= 0) return null;
                return {
                    _id: tx._id,
                    claimId: '-',
                    customerName: tx.customerName || '-',
                    deviceModel: 'คืนเงินสละสิทธิ์เครื่อง',
                    claimDate: tx.transactionDate,
                    totalCost: paidAmt
                };
            }).filter(Boolean);

            items = [...rawClaims, ...formattedRefunds].sort((a, b) => new Date(b.claimDate) - new Date(a.claimDate));

        } else if (type === 'active') {
            // Need to populate the warranty list. Note that devicePrice / maxLimit / usedCoverage might need manual calc here or in pipeline.
            // Simplified using straightforward find + lean, and calculating remaining limit on the fly based on maxLimit = price * 0.7 
            // but the warranty aggregate has complex logic for currentLimit depending on installmentsPaid.
            // Let's use the same logic we used for the active aggregate count, but fetch docs.
            items = await Warranty.find({
                ...warrantyMatch,
                'warrantyDates.end': { $gte: now }
            })
                .sort({ 'warrantyDates.end': 1 })
                .lean();

        } else if (type === 'overdue') {
            const claims = await Claim.find({
                ...claimMatch,
                status: 'รอเคลม'
            }).lean();

            items = claims.filter(c => {
                const lastUpdate = c.updates && c.updates.length > 0
                    ? c.updates[c.updates.length - 1].date
                    : (c.claimDate || c.createdAt);
                const lastUpdateDate = new Date(lastUpdate);
                const daysSinceUpdate = Math.floor((now - lastUpdateDate.getTime()) / 86400000);
                if (daysSinceUpdate >= 5) {
                    c.daysSinceUpdate = daysSinceUpdate;
                    c.lastUpdateDate = lastUpdateDate;
                    return true;
                }
                return false;
            }).sort((a, b) => b.daysSinceUpdate - a.daysSinceUpdate);
        } else {
            return res.status(400).json({ success: false, message: 'Invalid report type' });
        }

        return res.json({ success: true, items });
    } catch (err) {
        return res.status(500).json({ success: false, message: err.message });
    }
});

// ═══════════════════════════════════════════════════════════════════
// STAFF CRUD API ROUTES (Admin Only)
// ═══════════════════════════════════════════════════════════════════

// Get all staff
app.get('/api/staff', checkAdminRole, async (req, res) => {
    try {
        const staff = await Staff.find({}, { password: 0 }).sort({ createdAt: -1 });
        res.json(staff);
    } catch (err) {
        res.status(500).json({ success: false, message: err.message });
    }
});

// Create new staff
async function resolveStaffShopName(role, shopName) {
    if (role !== 'sales') return 'EasyCare';
    const name = String(shopName || '').trim();
    if (!name || !await Shop.exists({ shopName: name })) {
        throw new Error('กรุณาเลือกร้านค้าสำหรับพนักงานขายจากรายชื่อร้านค้า');
    }
    return name;
}

app.post('/api/staff', checkAdminRole, async (req, res) => {
    try {
        const { username, password, staffName, role, status } = req.body;

        const existingStaff = await Staff.findOne({ username });
        if (existingStaff) {
            return res.status(400).json({ success: false, message: 'Username already exists' });
        }

        const shopName = await resolveStaffShopName(role || 'sales', req.body.shopName);

        const staffId = 'STF' + Math.floor(Math.random() * 1000).toString().padStart(3, '0');
        // Derive staffPosition from role for backward compatibility
        let staffPosition = 'เจ้าหน้าที่';
        if (role === 'admin') staffPosition = 'ผู้ดูแลระบบ';
        else if (role === 'approver') staffPosition = 'ผู้อนุมัติ';
        else staffPosition = 'พนักงานขาย';

        const newStaff = new Staff({ staffId, staffName, staffPosition, username, password, role, shopName, status: status || 'active' });
        await newStaff.save();

        const insertedStaff = await Staff.findById(newStaff._id, { password: 0 });

        await recordAuditLog(req, {
            module: 'STAFF',
            actionType: 'CREATE',
            action: 'เพิ่มพนักงานใหม่',
            detail: `สร้างบัญชีพนักงานใหม่: ${staffName} (User: ${username}, ตำแหน่ง: ${staffPosition}, สิทธิ์: ${role})`,
            targetId: staffId,
            targetType: 'Staff',
            metadata: { username, staffName, role, staffPosition, shopName, status: status || 'active' }
        });

        res.status(201).json({ success: true, staff: insertedStaff });
    } catch (err) {
        res.status(400).json({ success: false, message: err.message });
    }
});

// Update staff
app.put('/api/staff/:id', checkAdminRole, async (req, res) => {
    try {
        const { staffName, role, password, status } = req.body;
        const targetStaff = await Staff.findById(req.params.id);
        if (!targetStaff) return res.status(404).json({ success: false, message: 'Staff not found' });
        const shopName = await resolveStaffShopName(role || targetStaff.role,
            req.body.shopName === undefined ? targetStaff.shopName : req.body.shopName);

        // Safety check: Prevent suspending the last active administrator
        if (status === 'suspended') {
            if (targetStaff && targetStaff.role === 'admin') {
                const activeAdminCount = await Staff.countDocuments({ role: 'admin', status: 'active', _id: { $ne: req.params.id } });
                if (activeAdminCount === 0) {
                    return res.status(400).json({ success: false, message: 'ไม่สามารถระงับผู้ดูแลระบบคนสุดท้ายได้' });
                }
            }
        }

        // Build update object
        const updateData = { staffName, role, shopName };
        if (status) {
            updateData.status = status;
        }

        if (role === 'admin') updateData.staffPosition = 'ผู้ดูแลระบบ';
        else if (role === 'approver') updateData.staffPosition = 'ผู้อนุมัติ';
        else updateData.staffPosition = 'พนักงานขาย';

        if (password && password.trim() !== '') {
            updateData.password = password;
        }

        const updatedStaff = await Staff.findByIdAndUpdate(
            req.params.id,
            updateData,
            { new: true, runValidators: true, select: '-password' }
        );

        if (!updatedStaff) return res.status(404).json({ success: false, message: 'Staff not found' });

        await recordAuditLog(req, {
            module: 'STAFF',
            actionType: 'UPDATE',
            action: 'แก้ไขข้อมูลพนักงาน',
            detail: `แก้ไขข้อมูลพนักงาน: ${updatedStaff.staffName} (User: ${updatedStaff.username}, สิทธิ์: ${updatedStaff.role})`,
            targetId: updatedStaff.staffId || req.params.id,
            targetType: 'Staff',
            changes: {
                before: { staffName: targetStaff?.staffName, role: targetStaff?.role, status: targetStaff?.status, shopName: targetStaff?.shopName },
                after: { staffName: updatedStaff.staffName, role: updatedStaff.role, status: updatedStaff.status, shopName: updatedStaff.shopName }
            }
        });

        res.json({ success: true, staff: updatedStaff });
    } catch (err) {
        res.status(400).json({ success: false, message: err.message });
    }
});

// Delete staff
app.delete('/api/staff/:id', checkAdminRole, async (req, res) => {
    try {
        const deletedStaff = await Staff.findByIdAndDelete(req.params.id);
        if (!deletedStaff) return res.status(404).json({ success: false, message: 'Staff not found' });

        await recordAuditLog(req, {
            module: 'STAFF',
            actionType: 'DELETE',
            action: 'ลบบัญชีพนักงาน',
            detail: `ลบบัญชีพนักงาน: ${deletedStaff.staffName} (User: ${deletedStaff.username}, รหัส: ${deletedStaff.staffId})`,
            targetId: deletedStaff.staffId || req.params.id,
            targetType: 'Staff',
            metadata: { username: deletedStaff.username, staffName: deletedStaff.staffName, role: deletedStaff.role }
        });

        res.json({ success: true, message: 'Staff deleted successfully' });
    } catch (err) {
        res.status(500).json({ success: false, message: err.message });
    }
});

// Get all warranties (Enriched with Member Data)
app.get('/api/warranties', async (req, res) => {
    try {
        try {
            await expireOverdueInstallments();
        } catch (e) {
            console.error('expireOverdueInstallments failed:', e);
        }

        // Build dynamic filter from query params
        let filterMatch = buildWarrantyFilterMatch(req.query);

        // Handle status filter for dashboard
        filterMatch = applyDashStatusFilter(filterMatch, req.query.status);

        const pipeline = [
            ...(Object.keys(filterMatch).length > 0 ? [{ $match: filterMatch }] : []),
            { $sort: { createdAt: -1 } },
            {
                $lookup: {
                    from: 'members',
                    localField: 'memberId',
                    foreignField: 'memberId',
                    as: 'memberInfo'
                }
            },
            {
                $lookup: {
                    from: 'claims',
                    localField: '_id',
                    foreignField: 'warrantyId',
                    as: 'claims'
                }
            },
            {
                $addFields: {
                    'customer.citizenId': { $arrayElemAt: ['$memberInfo.citizenId', 0] },
                    'customer.facebook': { $arrayElemAt: ['$memberInfo.facebook', 0] },
                    'customer.id': '$memberId',
                    'totalClaimAmount': { $sum: '$claims.totalCost' },
                    claimId: { $arrayElemAt: ['$claims.claimId', -1] }
                }
            },
            {
                $addFields: {
                    devicePrice: { $ifNull: ['$devicePrice', '$device.deviceValue'] },
                    installmentsPaid: {
                        $let: {
                            vars: {
                                paidCount: {
                                    $size: {
                                        $filter: {
                                            input: { $ifNull: ['$payment.schedule', []] },
                                            as: 's',
                                            cond: { $eq: ['$$s.status', 'Paid'] }
                                        }
                                    }
                                }
                            },
                            in: {
                                $cond: [
                                    { $eq: ['$payment.method', 'Installment'] },
                                    { $min: [3, '$$paidCount'] },
                                    3
                                ]
                            }
                        }
                    },
                    usedCoverage: { $ifNull: ['$usedCoverage', '$totalClaimAmount'] }
                }
            },
            {
                $addFields: {
                    packageCap: {
                        $ifNull: [
                            '$package.coverageCap',
                            {
                                $switch: {
                                    branches: [
                                        { case: { $eq: ['$package.plan', 'Package 1'] }, then: 5000 },
                                        { case: { $eq: ['$package.plan', 'Package 2'] }, then: 10000 },
                                        { case: { $eq: ['$package.plan', 'Package 3'] }, then: 15000 },
                                        { case: { $eq: ['$package.plan', 'Package 4'] }, then: 20000 },
                                        { case: { $eq: ['$package.plan', 'Package 5'] }, then: 25000 },
                                        { case: { $eq: ['$package.plan', 'Package 6'] }, then: 30000 },
                                        { case: { $eq: ['$package.plan', 'Package 7'] }, then: 35000 },
                                        { case: { $eq: ['$package.plan', 'Package 8'] }, then: 40000 },
                                        { case: { $eq: ['$package.plan', 'Package 9'] }, then: 45000 },
                                        { case: { $eq: ['$package.plan', 'Package 10'] }, then: 50000 }
                                    ],
                                    default: 999999999
                                }
                            }
                        ]
                    }
                }
            },
            {
                $addFields: {
                    maxLimit: {
                        $ifNull: [
                            '$package.maxLimitSnapshot',
                            { $floor: { $min: [{ $ifNull: ['$device.deviceValue', '$devicePrice'] }, '$packageCap'] } }
                        ]
                    }
                }
            },
            {
                $addFields: {
                    currentLimit: {
                        $switch: {
                            branches: [
                                { case: { $gte: ['$installmentsPaid', 3] }, then: { $floor: { $multiply: ['$maxLimit', 1.0] } } },
                                { case: { $eq: ['$installmentsPaid', 2] }, then: { $floor: { $multiply: ['$maxLimit', 0.30] } } },
                                { case: { $eq: ['$installmentsPaid', 1] }, then: { $floor: { $multiply: ['$maxLimit', 0.10] } } }
                            ],
                            default: { $floor: { $multiply: ['$maxLimit', 0.10] } }
                        }
                    }
                }
            },
            {
                $addFields: {
                    remainingLimit: { $max: [0, { $subtract: ['$currentLimit', '$usedCoverage'] }] }
                }
            },
            { $project: { memberInfo: 0, claims: 0 } }
        ];

        const warranties = await Warranty.aggregate(pipeline);
        res.json(warranties);
    } catch (err) {
        res.status(500).json({ message: err.message });
    }
});

// Upload multiple images (generic)
app.post('/api/upload', genericUpload.array('images', 10), (req, res) => {
    try {
        if (!req.files || req.files.length === 0) {
            return res.status(400).json({ success: false, message: 'No files uploaded' });
        }
        const fileUrls = req.files.map(file => file.path);
        res.json({ success: true, urls: fileUrls });
    } catch (err) {
        res.status(500).json({ success: false, message: err.message });
    }
});

// Upload phone details images
app.post('/api/upload/phonedetails', phoneDetailsUpload.array('images', 30), (req, res) => {
    try {
        if (!req.files || req.files.length === 0) {
            return res.status(400).json({ success: false, message: 'No files uploaded' });
        }
        const fileUrls = req.files.map(file => file.path);
        res.json({ success: true, urls: fileUrls });
    } catch (err) {
        res.status(500).json({ success: false, message: err.message });
    }
});

// Create new warranty
app.post('/api/warranties', async (req, res) => {
    try {
        const { memberId, shopName, customer, device } = req.body;

        // บังคับข้อมูลสมาชิกทุกช่อง
        if (!shopName || !shopName.trim()) {
            return res.status(400).json({ message: 'กรุณาระบุร้านค้า (Shop)' });
        }
        if (!memberId || !memberId.trim()) {
            return res.status(400).json({ message: 'กรุณาระบุรหัสสมาชิก' });
        }
        if (!customer || !customer.firstName || !customer.lastName || !customer.phone || !customer.dob || customer.age === undefined || !customer.address) {
            return res.status(400).json({ message: 'ข้อมูลสมาชิกไม่ครบถ้วน กรุณากรอกข้อมูลสมาชิกให้ครบทุกช่อง' });
        }

        if (!device || !device.deviceCondition || !['New', 'Second-hand'].includes(device.deviceCondition)) {
            return res.status(400).json({ message: 'กรุณาระบุสภาพเครื่อง (มือ 1 หรือ มือ 2)' });
        }

        if (!device || !device.officialWarrantyEnd) {
            return res.status(400).json({ message: 'กรุณาระบุวันสิ้นสุดประกันศูนย์' });
        }
        const oweDate = new Date(device.officialWarrantyEnd);
        if (isNaN(oweDate.getTime())) {
            return res.status(400).json({ message: 'วันสิ้นสุดประกันศูนย์ไม่ถูกต้อง' });
        }

        const fullPrice = parseFloat(req.body.devicePrice);
        if (!fullPrice || isNaN(fullPrice) || fullPrice <= 0) {
            return res.status(400).json({ message: 'กรุณาระบุราคาเครื่องเต็ม ณ ปัจจุบัน (ต้องมากกว่า 0 บาท)' });
        }

        // Validate device against active Product Catalog
        if (device) {
            const catError = await validateProductCatalogFields(device);
            if (catError) return res.status(400).json({ message: catError });
        }

        // Generate Unique 7-digit Policy Number
        let policyNumber;
        let isUnique = false;
        while (!isUnique) {
            policyNumber = Math.floor(1000000 + Math.random() * 9000000).toString(); // 7 digits
            const existingPolicy = await Warranty.findOne({ policyNumber });
            if (!existingPolicy) isUnique = true;
        }

        const nowDupCheck = new Date();
        const activeWarrantyDupFilter = {
            approvalStatus: { $ne: 'rejected' },
            forceExpired: { $ne: true },
            $or: [
                { 'warrantyDates.end': { $gte: nowDupCheck } },
                { 'warrantyDates.end': { $exists: false } },
                { 'warrantyDates.end': null }
            ]
        };

        if (device && device.serial) {
            const existingSerial = await Warranty.findOne({ 'device.serial': device.serial, ...activeWarrantyDupFilter });
            if (existingSerial) return res.status(400).json({ message: 'Serial นี้ถูกลงทะเบียนแล้วในสัญญาที่ยังไม่หมดอายุ' });
        }

        if (device && device.imei) {
            const existingImei = await Warranty.findOne({ 'device.imei': device.imei, ...activeWarrantyDupFilter });
            if (existingImei) return res.status(400).json({ message: 'IMEI นี้ถูกลงทะเบียนแล้วในสัญญาที่ยังไม่หมดอายุ' });
        }

        if (!req.body.payment || req.body.payment.method !== 'finance') {
            delete req.body.financeDetails;
        }

        const newWarranty = new Warranty({
            ...req.body,
            policyNumber,
            approvalStatus: 'pending'
        });

        if (newWarranty.payment && newWarranty.payment.method !== 'finance') {
            newWarranty.financeDetails = undefined;
            newWarranty.set('financeDetails', undefined);
        }

        // Snapshot package & finance details at the exact moment of creation
        // so future changes in Package Management NEVER alter existing policies!
        try {
            const planName = newWarranty.package?.plan;
            if (planName) {
                const pkgDoc = await InstallmentPlan.findOne({ tierName: planName }).lean();
                const LEGACY_CAPS = {
                    'Package 1': 5000, 'Package 2': 10000, 'Package 3': 15000, 'Package 4': 20000, 'Package 5': 25000,
                    'Package 6': 30000, 'Package 7': 35000, 'Package 8': 40000, 'Package 9': 45000, 'Package 10': 50000
                };
                const baseDevVal = Number(newWarranty.device?.deviceValue ?? Math.floor(Number(newWarranty.devicePrice || 0) * 0.70));
                const cap = Number(newWarranty.package?.coverageCap) || Number(pkgDoc?.maxDeviceValue) || LEGACY_CAPS[planName] || baseDevVal;
                newWarranty.package.coverageCap = cap;
                newWarranty.package.maxLimitSnapshot = Math.floor(Math.min(baseDevVal, cap));
                if (!newWarranty.package.basePrice) {
                    newWarranty.package.basePrice = Number(pkgDoc?.packagePrice) || Number(newWarranty.package?.price) || 0;
                }
                if (pkgDoc) {
                    if (newWarranty.package.minDeviceValue === undefined) newWarranty.package.minDeviceValue = pkgDoc.minDeviceValue;
                    if (newWarranty.package.maxDeviceValue === undefined) newWarranty.package.maxDeviceValue = pkgDoc.maxDeviceValue;
                }
                if (newWarranty.payment?.method === 'finance' && newWarranty.financeDetails) {
                    const months = Number(newWarranty.financeDetails.financeMonths || 0);
                    if (newWarranty.financeDetails.downPayment === undefined) {
                        newWarranty.financeDetails.downPayment = Number(pkgDoc?.downPayment ?? 0);
                    }
                    if (!newWarranty.financeDetails.monthlyAmount && pkgDoc && Array.isArray(pkgDoc.installmentPlans)) {
                        const matchedPlan = pkgDoc.installmentPlans.find(p => Number(p.months) === months);
                        if (matchedPlan) newWarranty.financeDetails.monthlyAmount = Number(matchedPlan.monthlyAmount || 0);
                    }
                    if (newWarranty.financeDetails.financedAmount === undefined) {
                        newWarranty.financeDetails.financedAmount = Math.max(0, Number(newWarranty.package.basePrice || newWarranty.package.price || 0) - Number(newWarranty.financeDetails.downPayment || 0));
                    }
                }
            }
        } catch (snapErr) {
            console.error('Failed to snapshot package config on warranty creation:', snapErr);
        }

        // Enforce installmentsPaid from payment data in DB (do not trust client input)
        try {
            if (newWarranty.payment && newWarranty.payment.method === 'Installment') {
                const paidCount = (Array.isArray(newWarranty.payment.schedule) ? newWarranty.payment.schedule : [])
                    .filter(s => s && s.status === 'Paid').length;
                newWarranty.installmentsPaid = Math.min(3, Math.max(0, paidCount));
            } else {
                newWarranty.installmentsPaid = 3;
            }
        } catch (e) {
            console.error('Failed to calc installmentsPaid on create:', e);
        }
        await newWarranty.save();

        if (newWarranty.approvalStatus === 'pending') {
            if (io) {
                const firstName = (newWarranty.customer && newWarranty.customer.firstName) ? newWarranty.customer.firstName : '';
                const lastName = (newWarranty.customer && newWarranty.customer.lastName) ? newWarranty.customer.lastName : '';
                const customerName = `${firstName} ${lastName}`.trim() || '-';
                io.emit('urgent_approval_needed', {
                    warrantyId: newWarranty._id.toString(),
                    policyNumber: newWarranty.policyNumber,
                    customerName
                });
            }

            // แจ้งเตือนสัญญารอการอนุมัติผ่าน LINE
            notifyWarrantyPending(newWarranty).catch(err => {
                console.error('⚠️ [LINE Notify] Error sending pending warranty alert:', err.message);
            });
        }

        // Create FinanceTransaction immediately after creation if payment is recorded
        if (newWarranty.payment && (newWarranty.payment.paidCash > 0 || newWarranty.payment.paidTransfer > 0 || (newWarranty.payment.schedule && newWarranty.payment.schedule[0] && (newWarranty.payment.schedule[0].paidCash > 0 || newWarranty.payment.schedule[0].paidTransfer > 0)))) {
            const isInstallment = newWarranty.payment.method === 'Installment';
            const initialPayment = isInstallment && newWarranty.payment.schedule && newWarranty.payment.schedule[0] ? newWarranty.payment.schedule[0] : newWarranty.payment;

            const cash = Number(initialPayment.paidCash || 0);
            const transfer = Number(initialPayment.paidTransfer || 0);
            // Frontend might send cashReceived, transferAmount, changeAmount at root or we use paidCash
            const change = req.body.changeAmount ? Number(req.body.changeAmount) : 0;
            const net = (cash - change) + transfer;

            if (net > 0) {
                const firstName = (newWarranty.customer && newWarranty.customer.firstName) ? newWarranty.customer.firstName : '';
                const lastName = (newWarranty.customer && newWarranty.customer.lastName) ? newWarranty.customer.lastName : '';

                let pMethod = 'ไม่ระบุ';
                if (cash > 0 && transfer > 0) pMethod = 'เงินสด+โอนเงิน';
                else if (cash > 0) pMethod = 'เงินสด';
                else if (transfer > 0) pMethod = 'โอนเงิน';

                try {
                    await FinanceTransaction.create({
                        policyNumber: newWarranty.policyNumber,
                        customerName: `${firstName} ${lastName}`.trim() || '-',
                        actionType: 'ซื้อแพ็กเกจใหม่',
                        paymentMethod: pMethod,
                        cashReceived: cash,
                        transferAmount: transfer,
                        changeAmount: change,
                        netTotal: net,
                        branch: newWarranty.shopName || null,
                        evidenceUrl: req.body.evidenceUrl || null,
                        recordedBy: req.body.staffName || newWarranty.staffName || 'System'
                    });
                } catch (e) {
                    console.error('Failed to create FinanceTransaction:', e);
                }
            }
        }

        await recordAuditLog(req, {
            module: 'PACKAGES',
            actionType: 'CREATE',
            action: 'สร้างสัญญาใหม่',
            detail: `สร้างสัญญาใหม่เลขที่ ${newWarranty.policyNumber} (ลูกค้า: ${newWarranty.customer?.firstName || ''} ${newWarranty.customer?.lastName || ''}, รุ่น: ${newWarranty.device?.brand || ''} ${newWarranty.device?.model || ''}, ราคา: ${newWarranty.devicePrice || 0} บาท, สาขา: ${newWarranty.shopName || '-'})`,
            targetId: newWarranty.policyNumber,
            targetType: 'Warranty',
            metadata: {
                policyNumber: newWarranty.policyNumber,
                customerName: `${newWarranty.customer?.firstName || ''} ${newWarranty.customer?.lastName || ''}`,
                phone: newWarranty.customer?.phone,
                device: `${newWarranty.device?.brand || ''} ${newWarranty.device?.model || ''}`,
                devicePrice: newWarranty.devicePrice,
                shopName: newWarranty.shopName
            }
        });
        res.status(201).json(newWarranty);
    } catch (err) {
        res.status(400).json({ message: err.message });
    }
});

// Get warranties filtered by approvalStatus (Enriched with Member Data)
app.get('/api/warranties/pending', async (req, res) => {
    try {
        const status = req.query.status || 'pending';
        const baseMatch = {};
        if (status !== 'all') {
            baseMatch.approvalStatus = status;
        }

        // Merge with search/date filters
        const matchQuery = buildApprovalWarrantyFilterMatch(req.query, baseMatch);

        const warranties = await Warranty.aggregate([
            { $match: matchQuery },
            { $sort: { createdAt: -1 } },
            {
                $lookup: {
                    from: 'members',
                    localField: 'memberId',
                    foreignField: 'memberId',
                    as: 'memberInfo'
                }
            },
            {
                $lookup: {
                    from: 'claims',
                    localField: '_id',
                    foreignField: 'warrantyId',
                    as: 'claims'
                }
            },
            {
                $addFields: {
                    'customer.citizenId': { $arrayElemAt: ['$memberInfo.citizenId', 0] },
                    'customer.idCardImage': { $arrayElemAt: ['$memberInfo.idCardImage', 0] },
                    'customer.photo': { $arrayElemAt: ['$memberInfo.photo', 0] },
                    'customer.facebookLink': { $arrayElemAt: ['$memberInfo.facebookLink', 0] },
                    'customer.idCardAddress': { $arrayElemAt: ['$memberInfo.idCardAddress', 0] },
                    'customer.shippingAddress': { $arrayElemAt: ['$memberInfo.shippingAddress', 0] },
                    'customer.prefix': { $arrayElemAt: ['$memberInfo.prefix', 0] },
                    'customer.firstNameEn': { $arrayElemAt: ['$memberInfo.firstNameEn', 0] },
                    'customer.lastNameEn': { $arrayElemAt: ['$memberInfo.lastNameEn', 0] },
                    'customer.gender': { $arrayElemAt: ['$memberInfo.gender', 0] },
                    'customer.birthdate': { $arrayElemAt: ['$memberInfo.birthdate', 0] },
                    'customer.expiryDate': { $arrayElemAt: ['$memberInfo.expiryDate', 0] },
                    'customer.postalCode': { $arrayElemAt: ['$memberInfo.postalCode', 0] },
                    'customer.id': '$memberId',
                    'totalClaimAmount': { $sum: '$claims.totalCost' }
                }
            },
            {
                $addFields: {
                    devicePrice: { $ifNull: ['$devicePrice', '$device.deviceValue'] },
                    installmentsPaid: {
                        $let: {
                            vars: {
                                paidCount: {
                                    $size: {
                                        $filter: {
                                            input: { $ifNull: ['$payment.schedule', []] },
                                            as: 's',
                                            cond: { $eq: ['$$s.status', 'Paid'] }
                                        }
                                    }
                                }
                            },
                            in: {
                                $cond: [
                                    { $eq: ['$payment.method', 'Installment'] },
                                    { $min: [3, '$$paidCount'] },
                                    3
                                ]
                            }
                        }
                    },
                    usedCoverage: { $ifNull: ['$usedCoverage', '$totalClaimAmount'] }
                }
            },
            {
                $addFields: {
                    packageCap: {
                        $ifNull: [
                            '$package.coverageCap',
                            {
                                $switch: {
                                    branches: [
                                        { case: { $eq: ['$package.plan', 'Package 1'] }, then: 5000 },
                                        { case: { $eq: ['$package.plan', 'Package 2'] }, then: 10000 },
                                        { case: { $eq: ['$package.plan', 'Package 3'] }, then: 15000 },
                                        { case: { $eq: ['$package.plan', 'Package 4'] }, then: 20000 },
                                        { case: { $eq: ['$package.plan', 'Package 5'] }, then: 25000 },
                                        { case: { $eq: ['$package.plan', 'Package 6'] }, then: 30000 },
                                        { case: { $eq: ['$package.plan', 'Package 7'] }, then: 35000 },
                                        { case: { $eq: ['$package.plan', 'Package 8'] }, then: 40000 },
                                        { case: { $eq: ['$package.plan', 'Package 9'] }, then: 45000 },
                                        { case: { $eq: ['$package.plan', 'Package 10'] }, then: 50000 }
                                    ],
                                    default: 999999999
                                }
                            }
                        ]
                    }
                }
            },
            {
                $addFields: {
                    maxLimit: {
                        $ifNull: [
                            '$package.maxLimitSnapshot',
                            { $floor: { $min: [{ $ifNull: ['$device.deviceValue', '$devicePrice'] }, '$packageCap'] } }
                        ]
                    }
                }
            },
            {
                $addFields: {
                    currentLimit: {
                        $switch: {
                            branches: [
                                { case: { $gte: ['$installmentsPaid', 3] }, then: { $floor: { $multiply: ['$maxLimit', 1.0] } } },
                                { case: { $eq: ['$installmentsPaid', 2] }, then: { $floor: { $multiply: ['$maxLimit', 0.30] } } },
                                { case: { $eq: ['$installmentsPaid', 1] }, then: { $floor: { $multiply: ['$maxLimit', 0.10] } } }
                            ],
                            default: { $floor: { $multiply: ['$maxLimit', 0.10] } }
                        }
                    }
                }
            },
            {
                $addFields: {
                    remainingLimit: { $max: [0, { $subtract: ['$currentLimit', '$usedCoverage'] }] }
                }
            },
            { $project: { memberInfo: 0, claims: 0 } }
        ]);
        res.json(warranties);
    } catch (err) {
        res.status(500).json({ message: err.message });
    }
});

// Get pending warranty count for badge
app.get('/api/warranties/pending-count', async (req, res) => {
    try {
        const count = await Warranty.countDocuments({ approvalStatus: 'pending' });
        res.json({ count });
    } catch (err) {
        res.status(500).json({ message: err.message });
    }
});

// ═══════════════════════════════════════════════════════════════════
// SALES DASHBOARD SUMMARY API
// ═══════════════════════════════════════════════════════════════════
app.get('/api/dashboard/sales/summary', async (req, res) => {
    try {
        const now = new Date();
        const fiveDaysAgo = new Date(now.getTime() - 5 * 24 * 60 * 60 * 1000);

        // 1. Overdue Claims (not เสร็จสิ้น and updatedAt > 5 days ago)
        const overdueClaims = await Claim.countDocuments({
            status: { $ne: 'เสร็จสิ้น' },
            updatedAt: { $lt: fiveDaysAgo }
        });

        // 2. Pending Approvals
        const pendingApprovals = await Warranty.countDocuments({ approvalStatus: 'pending' });

        // 3. Unpaid Packages (payment status not Paid, or no payment recorded)
        const unpaidPackages = await Warranty.countDocuments({
            approvalStatus: { $ne: 'rejected' },
            $or: [
                { 'payment.status': 'Pending' },
                { 'payment.status': { $exists: false } },
                { 'payment.paidCash': { $in: [0, null] }, 'payment.paidTransfer': { $in: [0, null] }, 'payment.method': { $ne: 'Installment' } }
            ]
        });

        // 4. Due Installments (installments with status Pending and dueDate <= today)
        const dueInstallmentsResult = await Warranty.aggregate([
            { $match: { 'payment.method': 'Installment' } },
            { $unwind: '$payment.schedule' },
            {
                $match: {
                    'payment.schedule.status': 'Pending',
                    'payment.schedule.dueDate': { $lte: now }
                }
            },
            { $count: 'total' }
        ]);
        const installmentOverdue = (dueInstallmentsResult.length > 0) ? dueInstallmentsResult[0].total : 0;

        res.json({
            overdueClaims,
            pendingApprovals,
            unpaidPackages,
            installmentOverdue
        });
    } catch (err) {
        console.error('Sales summary error:', err);
        res.status(500).json({ message: err.message });
    }
});

// ═══════════════════════════════════════════════════════════════════
// APPROVER DASHBOARD SUMMARY API
// ═══════════════════════════════════════════════════════════════════
app.get('/api/dashboard/approver/summary', async (req, res) => {
    try {
        const now = new Date();
        const threeDaysAgo = new Date(now.getTime() - 3 * 24 * 60 * 60 * 1000);

        // Start of today (Thai time context usually, but local DB time for simplicity)
        const startOfToday = new Date();
        startOfToday.setHours(0, 0, 0, 0);

        // 1. All Pending
        const pendingApprovals = await Warranty.countDocuments({ approvalStatus: 'pending' });

        // 2. Approved but Unpaid
        const urgentPending = await Warranty.countDocuments({
            approvalStatus: 'Approved_Unpaid'
        });

        // 3. Approved Today
        const approvedToday = await Warranty.countDocuments({
            approvalStatus: { $in: ['approved', 'Approved_Unpaid', 'Approved_Paid'] },
            updatedAt: { $gte: startOfToday }
        });

        // 4. Rejected Today
        const rejectedToday = await Warranty.countDocuments({
            approvalStatus: 'rejected',
            updatedAt: { $gte: startOfToday }
        });

        // 5. Recent Pending (Top 5 Oldest)
        const recentPending = await Warranty.find({ approvalStatus: 'pending' })
            .sort({ createdAt: 1 })
            .limit(5)
            .select('policyNumber customer staffName createdAt');

        res.json({
            pendingApprovals,
            urgentPending,
            approvedToday,
            rejectedToday,
            recentPending
        });
    } catch (err) {
        console.error('Approver summary error:', err);
        res.status(500).json({ message: err.message });
    }
});

// Approve a warranty (2-Step: check payment status)
app.put('/api/warranties/:id/approve', async (req, res) => {
    try {
        const { approver } = req.body;
        const warranty = await Warranty.findById(req.params.id);
        if (!warranty) return res.status(404).json({ message: 'Record not found' });

        // Determine approval status based on payment
        const paymentStatus = (warranty.payment && warranty.payment.status) ? warranty.payment.status : 'Pending';
        const paidCash = Number((warranty.payment && warranty.payment.paidCash) || 0);
        const paidTransfer = Number((warranty.payment && warranty.payment.paidTransfer) || 0);
        const isPaid = paymentStatus === 'Paid' || paymentStatus === 'Partial' || (paidCash + paidTransfer) > 0;

        warranty.approvalStatus = isPaid ? 'Approved_Paid' : 'Approved_Unpaid';
        warranty.approver = approver;
        warranty.approvalDate = new Date();
        await warranty.save();

        await recordAuditLog(req, {
            module: 'APPROVAL',
            actionType: 'APPROVE',
            action: 'อนุมัติสัญญา',
            detail: `อนุมัติสัญญาเลขที่ ${warranty.policyNumber} (สถานะ: ${warranty.approvalStatus}) ผู้อนุมัติ: ${approver || 'System'}`,
            targetId: warranty.policyNumber,
            targetType: 'Warranty',
            metadata: { policyNumber: warranty.policyNumber, approvalStatus: warranty.approvalStatus, approver }
        });
        res.json({ success: true, warranty });
    } catch (err) {
        res.status(400).json({ message: err.message });
    }
});

// Reject a warranty
app.put('/api/warranties/:id/reject', async (req, res) => {
    try {
        const { reason, rejectBy } = req.body;
        const warranty = await Warranty.findByIdAndUpdate(
            req.params.id,
            {
                approvalStatus: 'rejected',
                rejectReason: reason,
                rejectBy: rejectBy,
                rejectDate: new Date()
            },
            { new: true }
        );
        if (!warranty) return res.status(404).json({ message: 'Record not found' });

        await recordAuditLog(req, {
            module: 'APPROVAL',
            actionType: 'REJECT',
            action: 'ปฏิเสธสัญญา',
            detail: `ปฏิเสธสัญญาเลขที่ ${warranty.policyNumber} โดย: ${rejectBy || 'System'} (เหตุผล: ${reason || 'ไม่ระบุ'})`,
            targetId: warranty.policyNumber,
            targetType: 'Warranty',
            metadata: { policyNumber: warranty.policyNumber, rejectReason: reason, rejectBy }
        });

        res.json({ success: true, warranty });
    } catch (err) {
        res.status(400).json({ message: err.message });
    }
});

// Request correction for a warranty
app.put('/api/warranties/:id/request-correction', async (req, res) => {
    try {
        const { reason, rejectBy } = req.body;
        const warranty = await Warranty.findByIdAndUpdate(
            req.params.id,
            {
                approvalStatus: 'needs_correction',
                rejectReason: reason,
                rejectBy: rejectBy,
                rejectDate: new Date()
            },
            { new: true }
        );
        if (!warranty) return res.status(404).json({ message: 'Record not found' });
        
        await recordAuditLog(req, {
            module: 'APPROVAL',
            actionType: 'CORRECTION',
            action: 'ส่งกลับแก้ไขสัญญา',
            detail: `ส่งกลับสัญญาเลขที่ ${warranty.policyNumber} ให้แก้ไข โดย: ${rejectBy || 'System'} (เหตุผล: ${reason || 'ไม่ระบุ'})`,
            targetId: warranty.policyNumber,
            targetType: 'Warranty',
            metadata: { policyNumber: warranty.policyNumber, reason, rejectBy }
        });

        res.json({ success: true, warranty });
    } catch (err) {
        res.status(400).json({ message: err.message });
    }
});

// Check for duplicate Serial or IMEI (excluding rejected and expired contracts)
app.get('/api/warranties/check-duplicate', async (req, res) => {
    try {
        const { type, value, excludeId } = req.query;
        if (!type || !value) return res.json({ exists: false });

        const now = new Date();
        const query = {
            approvalStatus: { $ne: 'rejected' },
            forceExpired: { $ne: true },
            $or: [
                { 'warrantyDates.end': { $gte: now } },
                { 'warrantyDates.end': { $exists: false } },
                { 'warrantyDates.end': null }
            ]
        };

        if (type === 'serial') {
            query['device.serial'] = value;
        } else if (type === 'imei') {
            query['device.imei'] = value;
        } else {
            return res.status(400).json({ message: 'Invalid type' });
        }

        // If editing, exclude the current record
        if (excludeId && mongoose.Types.ObjectId.isValid(excludeId)) {
            query._id = { $ne: excludeId };
        }

        const existing = await Warranty.findOne(query);
        res.json({ exists: !!existing });
    } catch (err) {
        res.status(500).json({ message: err.message });
    }
});

// Re-check toggle endpoint
app.patch('/api/warranties/:id/recheck', async (req, res) => {
    try {
        const { reChecked } = req.body;
        const warranty = await Warranty.findById(req.params.id);
        if (!warranty) return res.status(404).json({ success: false, message: 'Warranty not found' });

        warranty.reChecked = reChecked;
        warranty.reCheckedAt = reChecked ? new Date() : null;
        await warranty.save();

        res.json({ success: true, reChecked: warranty.reChecked });
    } catch (err) {
        console.error('Toggle Re-check Error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// Get active warranties only (approved) — for claim menu, including expired
app.get('/api/warranties/active', async (req, res) => {
    try {
        const baseMatch = {
            approvalStatus: { $in: ['approved', 'Approved_Paid'] }
        };

        // Merge with search/date filters
        const matchQuery = buildWarrantyFilterMatch(req.query, baseMatch);
        const statusFilter = String(req.query.status || 'all').trim();
        let postStatusMatch = null;
        if (statusFilter === 'active') {
            postStatusMatch = { claimStatus: { $ne: 'pending' }, 'warrantyDates.end': { $gt: new Date() } };
        } else if (statusFilter === 'pending') {
            postStatusMatch = { claimStatus: 'pending' };
        } else if (statusFilter === 'expired') {
            postStatusMatch = { claimStatus: { $ne: 'pending' }, 'warrantyDates.end': { $lte: new Date() } };
        }

        const warranties = await Warranty.aggregate([
            { $match: matchQuery },
            { $sort: { createdAt: -1 } },
            {
                $lookup: {
                    from: 'members',
                    localField: 'memberId',
                    foreignField: 'memberId',
                    as: 'memberInfo'
                }
            },
            {
                $lookup: {
                    from: 'claims',
                    localField: '_id',
                    foreignField: 'warrantyId',
                    as: 'claims'
                }
            },
            {
                $addFields: {
                    'customer.citizenId': { $arrayElemAt: ['$memberInfo.citizenId', 0] },
                    'customer.facebook': { $arrayElemAt: ['$memberInfo.facebook', 0] },
                    'customer.id': '$memberId',
                    'customer.idCardAddress': { $arrayElemAt: ['$memberInfo.idCardAddress', 0] },
                    'customer.shippingAddress': { $arrayElemAt: ['$memberInfo.shippingAddress', 0] },
                    'totalClaimAmount': { $sum: '$claims.totalCost' },
                    claimId: { $arrayElemAt: ['$claims.claimId', -1] },
                    claimStatus: {
                        $cond: [
                            {
                                $or: [
                                    { $eq: ['$claimStatus', 'pending'] },
                                    {
                                        $gt: [
                                            {
                                                $size: {
                                                    $filter: {
                                                        input: { $ifNull: ['$claims', []] },
                                                        as: 'c',
                                                        cond: { $in: ['$$c.status', ['รอเคลม', 'รอการตัดสินใจจากลูกค้า']] }
                                                    }
                                                }
                                            },
                                            0
                                        ]
                                    }
                                ]
                            },
                            'pending',
                            '$claimStatus'
                        ]
                    }
                }
            },
            ...(postStatusMatch ? [{ $match: postStatusMatch }] : []),
            {
                $addFields: {
                    devicePrice: { $ifNull: ['$devicePrice', '$device.deviceValue'] },
                    installmentsPaid: {
                        $let: {
                            vars: {
                                paidCount: {
                                    $size: {
                                        $filter: {
                                            input: { $ifNull: ['$payment.schedule', []] },
                                            as: 's',
                                            cond: { $eq: ['$$s.status', 'Paid'] }
                                        }
                                    }
                                }
                            },
                            in: {
                                $cond: [
                                    { $eq: ['$payment.method', 'Installment'] },
                                    { $min: [3, '$$paidCount'] },
                                    3
                                ]
                            }
                        }
                    },
                    usedCoverage: { $ifNull: ['$usedCoverage', '$totalClaimAmount'] }
                }
            },
            {
                $addFields: {
                    packageCap: {
                        $ifNull: [
                            '$package.coverageCap',
                            {
                                $switch: {
                                    branches: [
                                        { case: { $eq: ['$package.plan', 'Package 1'] }, then: 5000 },
                                        { case: { $eq: ['$package.plan', 'Package 2'] }, then: 10000 },
                                        { case: { $eq: ['$package.plan', 'Package 3'] }, then: 15000 },
                                        { case: { $eq: ['$package.plan', 'Package 4'] }, then: 20000 },
                                        { case: { $eq: ['$package.plan', 'Package 5'] }, then: 25000 },
                                        { case: { $eq: ['$package.plan', 'Package 6'] }, then: 30000 },
                                        { case: { $eq: ['$package.plan', 'Package 7'] }, then: 35000 },
                                        { case: { $eq: ['$package.plan', 'Package 8'] }, then: 40000 },
                                        { case: { $eq: ['$package.plan', 'Package 9'] }, then: 45000 },
                                        { case: { $eq: ['$package.plan', 'Package 10'] }, then: 50000 }
                                    ],
                                    default: 999999999
                                }
                            }
                        ]
                    }
                }
            },
            {
                $addFields: {
                    maxLimit: {
                        $ifNull: [
                            '$package.maxLimitSnapshot',
                            { $floor: { $min: [{ $ifNull: ['$device.deviceValue', '$devicePrice'] }, '$packageCap'] } }
                        ]
                    }
                }
            },
            {
                $addFields: {
                    currentLimit: {
                        $switch: {
                            branches: [
                                { case: { $gte: ['$installmentsPaid', 3] }, then: { $floor: { $multiply: ['$maxLimit', 1.0] } } },
                                { case: { $eq: ['$installmentsPaid', 2] }, then: { $floor: { $multiply: ['$maxLimit', 0.30] } } },
                                { case: { $eq: ['$installmentsPaid', 1] }, then: { $floor: { $multiply: ['$maxLimit', 0.10] } } }
                            ],
                            default: { $floor: { $multiply: ['$maxLimit', 0.10] } }
                        }
                    }
                }
            },
            {
                $addFields: {
                    remainingLimit: { $max: [0, { $subtract: ['$currentLimit', '$usedCoverage'] }] }
                }
            },
            { $project: { memberInfo: 0, claims: 0 } }
        ]);
        res.json(warranties);
    } catch (err) {
        res.status(500).json({ message: err.message });
    }
});

// Get single warranty (Enriched with Member Data)
app.get('/api/warranties/:id', async (req, res) => {
    try {
        const warranties = await Warranty.aggregate([
            { $match: { _id: new mongoose.Types.ObjectId(req.params.id) } },
            {
                $lookup: {
                    from: 'members',
                    localField: 'memberId',
                    foreignField: 'memberId',
                    as: 'memberInfo'
                }
            },
            {
                $lookup: {
                    from: 'claims',
                    localField: '_id',
                    foreignField: 'warrantyId',
                    as: 'claims'
                }
            },
            {
                $addFields: {
                    'customer.citizenId': { $arrayElemAt: ['$memberInfo.citizenId', 0] },
                    'customer.facebook': { $arrayElemAt: ['$memberInfo.facebook', 0] },
                    'customer.id': '$memberId',
                    'customer.idCardAddress': { $arrayElemAt: ['$memberInfo.idCardAddress', 0] },
                    'customer.shippingAddress': { $arrayElemAt: ['$memberInfo.shippingAddress', 0] },
                    'totalClaimAmount': { $sum: '$claims.totalCost' },
                    claimId: { $arrayElemAt: ['$claims.claimId', -1] }
                }
            },
            {
                $addFields: {
                    devicePrice: { $ifNull: ['$devicePrice', '$device.deviceValue'] },
                    installmentsPaid: {
                        $let: {
                            vars: {
                                paidCount: {
                                    $size: {
                                        $filter: {
                                            input: { $ifNull: ['$payment.schedule', []] },
                                            as: 's',
                                            cond: { $eq: ['$$s.status', 'Paid'] }
                                        }
                                    }
                                }
                            },
                            in: {
                                $cond: [
                                    { $eq: ['$payment.method', 'Installment'] },
                                    { $min: [3, '$$paidCount'] },
                                    3
                                ]
                            }
                        }
                    },
                    usedCoverage: { $ifNull: ['$usedCoverage', '$totalClaimAmount'] }
                }
            },
            {
                $addFields: {
                    packageCap: {
                        $ifNull: [
                            '$package.coverageCap',
                            {
                                $switch: {
                                    branches: [
                                        { case: { $eq: ['$package.plan', 'Package 1'] }, then: 5000 },
                                        { case: { $eq: ['$package.plan', 'Package 2'] }, then: 10000 },
                                        { case: { $eq: ['$package.plan', 'Package 3'] }, then: 15000 },
                                        { case: { $eq: ['$package.plan', 'Package 4'] }, then: 20000 },
                                        { case: { $eq: ['$package.plan', 'Package 5'] }, then: 25000 },
                                        { case: { $eq: ['$package.plan', 'Package 6'] }, then: 30000 },
                                        { case: { $eq: ['$package.plan', 'Package 7'] }, then: 35000 },
                                        { case: { $eq: ['$package.plan', 'Package 8'] }, then: 40000 },
                                        { case: { $eq: ['$package.plan', 'Package 9'] }, then: 45000 },
                                        { case: { $eq: ['$package.plan', 'Package 10'] }, then: 50000 }
                                    ],
                                    default: 999999999
                                }
                            }
                        ]
                    }
                }
            },
            {
                $addFields: {
                    maxLimit: {
                        $ifNull: [
                            '$package.maxLimitSnapshot',
                            { $floor: { $min: [{ $ifNull: ['$device.deviceValue', '$devicePrice'] }, '$packageCap'] } }
                        ]
                    }
                }
            },
            {
                $addFields: {
                    currentLimit: {
                        $switch: {
                            branches: [
                                { case: { $gte: ['$installmentsPaid', 3] }, then: { $floor: { $multiply: ['$maxLimit', 1.0] } } },
                                { case: { $eq: ['$installmentsPaid', 2] }, then: { $floor: { $multiply: ['$maxLimit', 0.30] } } },
                                { case: { $eq: ['$installmentsPaid', 1] }, then: { $floor: { $multiply: ['$maxLimit', 0.10] } } }
                            ],
                            default: { $floor: { $multiply: ['$maxLimit', 0.10] } }
                        }
                    }
                }
            },
            {
                $addFields: {
                    remainingLimit: { $max: [0, { $subtract: ['$currentLimit', '$usedCoverage'] }] }
                }
            },
            { $project: { memberInfo: 0, claims: 0 } }
        ]);

        if (!warranties || warranties.length === 0) {
            return res.status(404).json({ message: 'Record not found' });
        }
        res.json(warranties[0]);
    } catch (err) {
        res.status(500).json({ message: err.message });
    }
});

function getWarrantyChanges(oldData, newData) {
    const changes = [];
    
    const checkField = (oldVal, newVal, label) => {
        const o = (oldVal !== undefined && oldVal !== null) ? String(oldVal).trim() : '';
        const n = (newVal !== undefined && newVal !== null) ? String(newVal).trim() : '';
        if (o !== n && newVal !== undefined) {
            changes.push(`${label} (เปลี่ยนจาก "${o || '-'}" เป็น "${n || '-'}");`);
        }
    };
    
    const checkNumber = (oldVal, newVal, label) => {
        if (newVal === undefined) return;
        const o = (oldVal !== undefined && oldVal !== null) ? Number(oldVal) : 0;
        const n = (newVal !== undefined && newVal !== null) ? Number(newVal) : 0;
        if (o !== n) {
            changes.push(`${label} (เปลี่ยนจาก "${o.toLocaleString()}" เป็น "${n.toLocaleString()}");`);
        }
    };

    checkField(oldData.shopName, newData.shopName, 'สาขาร้านค้า');
    checkField(oldData.protectionType, newData.protectionType, 'ประเภทคุ้มครอง');
    checkNumber(oldData.devicePrice, newData.devicePrice, 'ราคาเครื่องเต็ม');

    if (newData.customer) {
        checkField(oldData.customer?.firstName, newData.customer.firstName, 'ชื่อจริง');
        checkField(oldData.customer?.lastName, newData.customer.lastName, 'นามสกุล');
        checkField(oldData.customer?.phone, newData.customer.phone, 'เบอร์โทร');
        checkField(oldData.customer?.address, newData.customer.address, 'ที่อยู่');
    }
    
    if (newData.device) {
        checkField(oldData.device?.type, newData.device.type, 'ประเภทอุปกรณ์');
        checkField(oldData.device?.model, newData.device.model, 'รุ่น');
        checkField(oldData.device?.color, newData.device.color, 'สี');
        checkField(oldData.device?.capacity, newData.device.capacity, 'ความจุ');
        checkField(oldData.device?.serial, newData.device.serial, 'เลข Serial');
        checkField(oldData.device?.imei, newData.device.imei, 'เลข IMEI');
        checkNumber(oldData.device?.deviceValue, newData.device.deviceValue, 'ราคา 70%');
        checkField(oldData.device?.deviceCondition, newData.device.deviceCondition, 'สภาพเครื่อง');
        if (newData.device.officialWarrantyEnd !== undefined) {
            const oldOWE = oldData.device?.officialWarrantyEnd ? new Date(oldData.device.officialWarrantyEnd).toLocaleDateString('th-TH') : '-';
            const newOWE = newData.device.officialWarrantyEnd ? new Date(newData.device.officialWarrantyEnd).toLocaleDateString('th-TH') : '-';
            checkField(oldOWE, newOWE, 'วันสิ้นสุดประกันศูนย์');
        }
    }

    if (newData.devicePrice !== undefined) {
        checkNumber(oldData.devicePrice, newData.devicePrice, 'ราคาเครื่องเต็ม');
    }
    
    if (newData.package) {
        checkField(oldData.package?.plan, newData.package.plan, 'แพ็กเกจ');
        checkNumber(oldData.package?.price, newData.package.price, 'ราคาแพ็กเกจ');
    }
    
    if (newData.warrantyDates) {
        if (newData.warrantyDates.start) {
            const oldStart = oldData.warrantyDates?.start ? new Date(oldData.warrantyDates.start).toLocaleDateString('th-TH') : '-';
            const newStart = new Date(newData.warrantyDates.start).toLocaleDateString('th-TH');
            if (oldStart !== newStart) {
                changes.push(`วันเริ่มต้นคุ้มครอง (เปลี่ยนจาก "${oldStart}" เป็น "${newStart}");`);
            }
        }
        if (newData.warrantyDates.end) {
            const oldEnd = oldData.warrantyDates?.end ? new Date(oldData.warrantyDates.end).toLocaleDateString('th-TH') : '-';
            const newEnd = new Date(newData.warrantyDates.end).toLocaleDateString('th-TH');
            if (oldEnd !== newEnd) {
                changes.push(`วันสิ้นสุดคุ้มครอง (เปลี่ยนจาก "${oldEnd}" เป็น "${newEnd}");`);
            }
        }
    }

    const formatPaymentMethod = (m) => {
        if (!m) return '-';
        if (m === 'finance') return 'ผ่อนด้วยไฟแนนซ์';
        if (m === 'Full Payment') return 'ชำระเต็มจำนวน';
        if (m === 'Installment') return 'แบ่งชำระ 3 งวด';
        return m;
    };

    if (newData.payment) {
        const oldMethod = oldData.payment?.method;
        const newMethod = newData.payment?.method;
        if (newMethod !== undefined && oldMethod !== newMethod) {
            changes.push(`วิธีการชำระเงิน (เปลี่ยนจาก "${formatPaymentMethod(oldMethod)}" เป็น "${formatPaymentMethod(newMethod)}");`);
        }
    }

    // ตรวจสอบรายละเอียดสัญญาไฟแนนซ์
    const oldMethod = oldData.payment?.method;
    const newMethod = (newData.payment && newData.payment.method) ? newData.payment.method : oldMethod;

    if (newMethod === 'finance') {
        const oldFin = oldData.financeDetails || {};
        const newFin = newData.financeDetails || {};

        const oldProvider = oldFin.provider ? String(oldFin.provider).trim() : '';
        const newProvider = newFin.provider ? String(newFin.provider).trim() : '';
        if (newFin.provider !== undefined && oldProvider !== newProvider) {
            changes.push(`บริษัทไฟแนนซ์ (เปลี่ยนจาก "${oldProvider || '-'}" เป็น "${newProvider || '-'}");`);
        }

        const oldMonths = (oldFin.financeMonths !== undefined && oldFin.financeMonths !== null) ? Number(oldFin.financeMonths) : null;
        const newMonths = (newFin.financeMonths !== undefined && newFin.financeMonths !== null) ? Number(newFin.financeMonths) : null;
        if (newMonths !== null && oldMonths !== newMonths) {
            const oldStr = oldMonths ? `${oldMonths} เดือน` : '-';
            const newStr = `${newMonths} เดือน`;
            changes.push(`ระยะเวลาผ่อนไฟแนนซ์ (เปลี่ยนจาก "${oldStr}" เป็น "${newStr}");`);
        }

        const oldDueDay = (oldFin.financeDueDay !== undefined && oldFin.financeDueDay !== null) ? Number(oldFin.financeDueDay) : null;
        const newDueDay = (newFin.financeDueDay !== undefined && newFin.financeDueDay !== null) ? Number(newFin.financeDueDay) : null;
        if (newDueDay !== null && oldDueDay !== newDueDay) {
            const oldStr = oldDueDay ? `วันที่ ${oldDueDay}` : '-';
            const newStr = `วันที่ ${newDueDay}`;
            changes.push(`วันที่ครบกำหนดชำระไฟแนนซ์ (เปลี่ยนจาก "${oldStr}" เป็น "${newStr}");`);
        }
    } else if (oldMethod === 'finance' && newMethod !== 'finance') {
        const oldProvider = oldData.financeDetails?.provider || '-';
        const oldMonths = oldData.financeDetails?.financeMonths ? `${oldData.financeDetails.financeMonths} เดือน` : '';
        changes.push(`รายละเอียดสัญญาไฟแนนซ์ (ยกเลิกสัญญาไฟแนนซ์เดิม: ${oldProvider} ${oldMonths});`);
    }
    
    return changes.join(' | ');
}

// Update warranty
app.put('/api/warranties/:id', async (req, res) => {
    try {
        const { memberId, ...updateData } = req.body;
        // memberId is immutable as per requirement
        delete updateData.staffName; // staffName (creator) is immutable

        // บังคับข้อมูลสมาชิกทุกช่อง
        if (updateData.shopName !== undefined && (!updateData.shopName || !updateData.shopName.trim())) {
            return res.status(400).json({ message: 'กรุณาระบุร้านค้า (Shop)' });
        }
        if (updateData.customer) {
            const { firstName, lastName, phone, dob, age, address } = updateData.customer;
            if (!firstName || !lastName || !phone || !dob || age === undefined || !address) {
                return res.status(400).json({ message: 'ข้อมูลสมาชิกไม่ครบถ้วน กรุณากรอกข้อมูลสมาชิกให้ครบทุกช่อง' });
            }
        }

        if (updateData.device) {
            if (updateData.device.deviceCondition !== undefined && !['New', 'Second-hand'].includes(updateData.device.deviceCondition)) {
                return res.status(400).json({ message: 'กรุณาระบุสภาพเครื่อง (มือ 1 หรือ มือ 2)' });
            }
            if (updateData.device.officialWarrantyEnd !== undefined) {
                if (!updateData.device.officialWarrantyEnd) {
                    return res.status(400).json({ message: 'กรุณาระบุวันสิ้นสุดประกันศูนย์' });
                }
                const oweDate = new Date(updateData.device.officialWarrantyEnd);
                if (isNaN(oweDate.getTime())) {
                    return res.status(400).json({ message: 'วันสิ้นสุดประกันศูนย์ไม่ถูกต้อง' });
                }
            }
            const catError = await validateProductCatalogFields(updateData.device);
            if (catError) return res.status(400).json({ message: catError });

            const nowDupUpdate = new Date();
            const activeWarrantyDupFilter = {
                _id: { $ne: req.params.id },
                approvalStatus: { $ne: 'rejected' },
                forceExpired: { $ne: true },
                $or: [
                    { 'warrantyDates.end': { $gte: nowDupUpdate } },
                    { 'warrantyDates.end': { $exists: false } },
                    { 'warrantyDates.end': null }
                ]
            };

            if (updateData.device.serial) {
                const existingSerial = await Warranty.findOne({ 'device.serial': updateData.device.serial, ...activeWarrantyDupFilter });
                if (existingSerial) return res.status(400).json({ message: 'Serial นี้ถูกลงทะเบียนแล้วในสัญญาที่ยังไม่หมดอายุ' });
            }
            if (updateData.device.imei) {
                const existingImei = await Warranty.findOne({ 'device.imei': updateData.device.imei, ...activeWarrantyDupFilter });
                if (existingImei) return res.status(400).json({ message: 'IMEI นี้ถูกลงทะเบียนแล้วในสัญญาที่ยังไม่หมดอายุ' });
            }
        }

        if (updateData.devicePrice !== undefined) {
            const fullPrice = parseFloat(updateData.devicePrice);
            if (!fullPrice || isNaN(fullPrice) || fullPrice <= 0) {
                return res.status(400).json({ message: 'กรุณาระบุราคาเครื่องเต็ม ณ ปัจจุบัน (ต้องมากกว่า 0 บาท)' });
            }
        }

        const currentWarranty = await Warranty.findById(req.params.id);
        if (!currentWarranty) return res.status(404).json({ message: 'Record not found' });

        // Calculate changes and save history
        const changeString = getWarrantyChanges(currentWarranty, req.body);
        if (changeString) {
            const editorName = req.body.editorName || req.body.staffName || 'System';
            const historyEntry = {
                editedBy: editorName,
                editedAt: new Date(),
                changes: changeString
            };
            updateData.editHistory = [...(currentWarranty.editHistory || []), historyEntry];
        }

        // If the warranty currently has approvalStatus 'needs_correction', reset it to 'pending' upon update
        const wasCorrection = currentWarranty.approvalStatus === 'needs_correction';
        if (wasCorrection) {
            updateData.approvalStatus = 'pending';
        }

        let updateOps = { ...updateData };
        // Preserve existing package snapshot if the package plan did not change
        if (updateOps.package && currentWarranty.package) {
            const oldPlan = currentWarranty.package.plan;
            const newPlan = updateOps.package.plan;
            const LEGACY_CAPS = {
                'Package 1': 5000, 'Package 2': 10000, 'Package 3': 15000, 'Package 4': 20000, 'Package 5': 25000,
                'Package 6': 30000, 'Package 7': 35000, 'Package 8': 40000, 'Package 9': 45000, 'Package 10': 50000
            };
            const baseDevVal = Number(updateOps.device?.deviceValue ?? currentWarranty.device?.deviceValue ?? Math.floor(Number(updateOps.devicePrice ?? currentWarranty.devicePrice ?? 0) * 0.70));
            if (oldPlan === newPlan) {
                const preservedCap = Number(currentWarranty.package.coverageCap) || LEGACY_CAPS[oldPlan] || baseDevVal;
                updateOps.package.coverageCap = preservedCap;
                updateOps.package.maxLimitSnapshot = Math.floor(Math.min(baseDevVal, preservedCap));
                updateOps.package.basePrice = Number(currentWarranty.package.basePrice) || Number(currentWarranty.package.price) || Number(updateOps.package.price) || 0;
                if (currentWarranty.package.minDeviceValue !== undefined) updateOps.package.minDeviceValue = currentWarranty.package.minDeviceValue;
                if (currentWarranty.package.maxDeviceValue !== undefined) updateOps.package.maxDeviceValue = currentWarranty.package.maxDeviceValue;
            } else if (newPlan) {
                const pkgDoc = await InstallmentPlan.findOne({ tierName: newPlan }).lean();
                const cap = Number(updateOps.package.coverageCap) || Number(pkgDoc?.maxDeviceValue) || LEGACY_CAPS[newPlan] || baseDevVal;
                updateOps.package.coverageCap = cap;
                updateOps.package.maxLimitSnapshot = Math.floor(Math.min(baseDevVal, cap));
                updateOps.package.basePrice = Number(updateOps.package.basePrice) || Number(pkgDoc?.packagePrice) || Number(updateOps.package.price) || 0;
                if (pkgDoc) {
                    updateOps.package.minDeviceValue = pkgDoc.minDeviceValue;
                    updateOps.package.maxDeviceValue = pkgDoc.maxDeviceValue;
                }
            }
        }
        if (updateData.payment && updateData.payment.method !== 'finance') {
            delete updateOps.financeDetails;
            updateOps.$unset = { ...(updateOps.$unset || {}), financeDetails: 1 };
        } else if (updateOps.financeDetails && currentWarranty.financeDetails) {
            const samePlan = (!updateOps.package || updateOps.package.plan === currentWarranty.package?.plan);
            const sameMonths = Number(updateOps.financeDetails.financeMonths) === Number(currentWarranty.financeDetails.financeMonths);
            if (samePlan && sameMonths && currentWarranty.financeDetails.monthlyAmount) {
                updateOps.financeDetails.monthlyAmount = currentWarranty.financeDetails.monthlyAmount;
                updateOps.financeDetails.downPayment = currentWarranty.financeDetails.downPayment ?? 0;
                updateOps.financeDetails.financedAmount = currentWarranty.financeDetails.financedAmount;
            }
        }

        const updated = await Warranty.findByIdAndUpdate(
            req.params.id,
            updateOps,
            { new: true, runValidators: true }
        );

        if (!updated) return res.status(404).json({ message: 'Record not found' });

        // Trigger Socket.io event for pending approval if reset to pending
        if (updated.approvalStatus === 'pending') {
            if (io) {
                const firstName = (updated.customer && updated.customer.firstName) ? updated.customer.firstName : '';
                const lastName = (updated.customer && updated.customer.lastName) ? updated.customer.lastName : '';
                const customerName = `${firstName} ${lastName}`.trim() || '-';
                io.emit('urgent_approval_needed', {
                    warrantyId: updated._id.toString(),
                    policyNumber: updated.policyNumber,
                    customerName
                });
            }

            // แจ้งเตือนสัญญาแก้ไขส่งมารออนุมัติซ้ำผ่าน LINE
            if (wasCorrection) {
                notifyWarrantyPending(updated, { isResubmit: true }).catch(err => {
                    console.error('⚠️ [LINE Notify] Error sending resubmitted warranty alert:', err.message);
                });
            }
        }

        // -------------------------------------------------------------
        // Sync FinanceTransaction with Warranty changes
        // -------------------------------------------------------------
        try {
            const customerFullName = `${updated.customer?.firstName || ''} ${updated.customer?.lastName || ''}`.trim() || '-';
            const isNowFinance = updated.payment && (updated.payment.method === 'finance' || updated.payment.method === 'Finance');
            const wasFinance = currentWarranty.payment && (currentWarranty.payment.method === 'finance' || currentWarranty.payment.method === 'Finance');
            const newProvider = (updated.financeDetails && updated.financeDetails.provider) ? String(updated.financeDetails.provider).trim() : null;
            const newBranch = updated.shopName || null;

            const FINANCE_TOTALS = {
                'Package 1': 699, 'Package 2': 899, 'Package 3': 1099, 'Package 4': 1299, 'Package 5': 1499,
                'Package 6': 1699, 'Package 7': 1899, 'Package 8': 2099, 'Package 9': 2299, 'Package 10': 2499
            };
            const planName = updated.package && updated.package.plan ? updated.package.plan : null;
            const planFullRevenue = Number(updated.package?.basePrice) || Number(updated.package?.price) || ((planName && FINANCE_TOTALS[planName]) ? FINANCE_TOTALS[planName] : 0);

            const oldMethod = currentWarranty.payment?.method;
            const newMethod = updated.payment?.method;
            const isMethodChanged = Boolean(oldMethod && newMethod && oldMethod !== newMethod);

            // เมื่อมีการเปลี่ยนวิธีการชำระเงิน ให้ล้างรายการธุรกรรมเดิมที่ยังไม่ได้รับเงิน เพื่อป้องกันยอดเงินซ้ำซ้อน
            if (isMethodChanged) {
                await FinanceTransaction.deleteMany({
                    policyNumber: updated.policyNumber,
                    financeReceived: { $ne: true },
                    actionType: { $nin: ['ชำระค่าซ่อมส่วนต่าง', 'คืนเงินชดเชยสละสิทธิ์เครื่อง'] }
                });
            }

            // Find all finance transactions for this policy (excluding claim excess / refund transactions)
            const existingTxs = await FinanceTransaction.find({
                policyNumber: updated.policyNumber,
                actionType: { $nin: ['ชำระค่าซ่อมส่วนต่าง', 'คืนเงินชดเชยสละสิทธิ์เครื่อง'] }
            });

            if (isNowFinance) {
                if (existingTxs.length > 0) {
                    for (const tx of existingTxs) {
                        const updateFields = {
                            customerName: customerFullName,
                            branch: newBranch,
                            financeProvider: newProvider
                        };

                        // If transaction is not yet received, keep amounts and display updated
                        if (!tx.financeReceived) {
                            const cash = Number(tx.cashReceived || 0);
                            const transfer = Number(tx.transferAmount || 0);
                            const change = Number(tx.changeAmount || 0);
                            const net = (cash - change) + transfer;
                            const updatedFinancedAmount = Math.max(0, planFullRevenue - net);

                            updateFields.fullRevenue = planFullRevenue;
                            updateFields.financedAmount = updatedFinancedAmount;
                            updateFields.financeDisplay = planFullRevenue.toString();
                            updateFields.actionType = 'ชำระงวดผ่อนด้วยไฟแนนซ์';
                            if (net === 0) {
                                updateFields.paymentMethod = 'ผ่อนดาวน์ 0 บาท';
                            }
                        }

                        await FinanceTransaction.findByIdAndUpdate(tx._id, { $set: updateFields });
                    }
                } else {
                    // Create finance transaction if none existed
                    const cash = Number(updated.payment?.paidCash || 0);
                    const transfer = Number(updated.payment?.paidTransfer || 0);
                    const net = cash + transfer;
                    const finAmount = Math.max(0, planFullRevenue - net);

                    let pMethod = 'ผ่อนดาวน์ 0 บาท';
                    if (cash > 0 && transfer > 0) pMethod = 'เงินสด+โอนเงิน';
                    else if (cash > 0) pMethod = 'เงินสด';
                    else if (transfer > 0) pMethod = 'โอนเงิน';

                    await FinanceTransaction.create({
                        policyNumber: updated.policyNumber,
                        customerName: customerFullName,
                        actionType: 'ชำระงวดผ่อนด้วยไฟแนนซ์',
                        paymentMethod: pMethod,
                        cashReceived: cash,
                        transferAmount: transfer,
                        changeAmount: 0,
                        netTotal: net,
                        fullRevenue: planFullRevenue,
                        financedAmount: finAmount,
                        financeDisplay: planFullRevenue.toString(),
                        financeProvider: newProvider,
                        financeReceived: false,
                        branch: newBranch,
                        recordedBy: req.body.editorName || req.body.staffName || 'System'
                    });
                }
            } else if (wasFinance && !isNowFinance) {
                // Switched from finance to non-finance
                for (const tx of existingTxs) {
                    if (!tx.financeReceived) {
                        if (tx.netTotal === 0 && (tx.cashReceived || 0) === 0 && (tx.transferAmount || 0) === 0) {
                            await FinanceTransaction.findByIdAndDelete(tx._id);
                        } else {
                            await FinanceTransaction.findByIdAndUpdate(tx._id, {
                                $set: {
                                    customerName: customerFullName,
                                    branch: newBranch,
                                    actionType: updated.payment?.method === 'Full Payment' ? 'ชำระเต็มจำนวน' : 'แบ่งชำระ',
                                    financedAmount: 0,
                                    financeDisplay: null,
                                    financeProvider: null
                                }
                            });
                        }
                    } else {
                        await FinanceTransaction.findByIdAndUpdate(tx._id, {
                            $set: {
                                customerName: customerFullName,
                                branch: newBranch
                            }
                        });
                    }
                }
            } else {
                // Non-finance warranty updated
                if (existingTxs.length > 0) {
                    await FinanceTransaction.updateMany(
                        { policyNumber: updated.policyNumber },
                        {
                            $set: {
                                customerName: customerFullName,
                                branch: newBranch
                            }
                        }
                    );
                }
            }
        } catch (syncErr) {
            console.error('⚠️ [Finance Sync] Error syncing FinanceTransaction on warranty update:', syncErr);
        }

        await recordAuditLog(req, {
            module: 'PACKAGES',
            actionType: 'UPDATE',
            action: 'แก้ไขข้อมูลสัญญา',
            detail: `แก้ไขข้อมูลสัญญาเลขที่ ${updated.policyNumber} (ลูกค้า: ${updated.customer?.firstName || ''} ${updated.customer?.lastName || ''})${changeString ? ' รายละเอียด: ' + changeString : ''}`,
            targetId: updated.policyNumber,
            targetType: 'Warranty',
            metadata: { policyNumber: updated.policyNumber, changesSummary: changeString },
            changes: {
                before: { customer: currentWarranty.customer, device: currentWarranty.device, devicePrice: currentWarranty.devicePrice },
                after: { customer: updated.customer, device: updated.device, devicePrice: updated.devicePrice }
            }
        });

        res.json(updated);
    } catch (err) {
        res.status(400).json({ message: err.message });
    }
});

// Update Payment Status
app.patch('/api/warranties/:id/payment', async (req, res) => {
    try {
        const { installmentNo, payAllRemaining, paidCash, paidTransfer, refId, changeAmount, evidenceUrl, evidenceUrls, staffName } = req.body;
        const warranty = await Warranty.findById(req.params.id);
        if (!warranty) return res.status(404).json({ message: 'Record not found' });

        if (payAllRemaining) {
            // Update all pending installments
            warranty.payment.status = 'Paid';
            warranty.payment.paidDate = new Date();
            warranty.payment.paidCash = (warranty.payment.paidCash || 0) + (paidCash || 0);
            warranty.payment.paidTransfer = (warranty.payment.paidTransfer || 0) + (paidTransfer || 0);

            warranty.payment.schedule.forEach(inst => {
                if (inst.status !== 'Paid') {
                    inst.status = 'Paid';
                    inst.paidDate = new Date();
                    inst.paidCash = paidCash; // Note: Usually shared or total is recorded
                    inst.paidTransfer = paidTransfer;
                    inst.refId = refId;
                }
            });
        } else if (installmentNo) {
            // Update specific installment
            const inst = warranty.payment.schedule.find(s => s.installmentNo === installmentNo);
            if (inst) {
                inst.status = 'Paid';
                inst.paidDate = new Date();
                inst.paidCash = paidCash;
                inst.paidTransfer = paidTransfer;
                inst.refId = refId;
            }

            // Check if all are paid
            const allPaid = warranty.payment.schedule.every(s => s.status === 'Paid');
            if (allPaid) {
                warranty.payment.status = 'Paid';
                warranty.payment.paidDate = new Date();
            }
        } else {
            // Update full payment
            warranty.payment.status = 'Paid';
            warranty.payment.paidDate = new Date();
            warranty.payment.paidCash = paidCash;
            warranty.payment.paidTransfer = paidTransfer;
            warranty.payment.refId = refId;
        }

        await warranty.save();

        // Auto-upgrade: Approved_Unpaid → Approved_Paid when payment is recorded
        if (warranty.approvalStatus === 'Approved_Unpaid') {
            warranty.approvalStatus = 'Approved_Paid';
            await warranty.save();
        }

        // Recalculate installmentsPaid based on DB payment schedule
        try {
            if (warranty.payment && warranty.payment.method === 'Installment') {
                const paidCount = (Array.isArray(warranty.payment.schedule) ? warranty.payment.schedule : [])
                    .filter(s => s && s.status === 'Paid').length;
                warranty.installmentsPaid = Math.min(3, Math.max(0, paidCount));
            } else {
                warranty.installmentsPaid = 3;
            }
            await warranty.save();
        } catch (e) {
            // If this fails, do not block payment update response
            console.error('Failed to recalc installmentsPaid:', e);
        }

        // Process Finance Transaction
        const cash = Number(paidCash || 0);
        const transfer = Number(paidTransfer || 0);
        const change = Number(changeAmount || 0);
        const net = (cash - change) + transfer;

        const isFinance = warranty.payment && (warranty.payment.method === 'Finance' || warranty.payment.method === 'finance');
        if (net > 0 || isFinance) {
            const firstName = (warranty.customer && warranty.customer.firstName) ? warranty.customer.firstName : '';
            const lastName = (warranty.customer && warranty.customer.lastName) ? warranty.customer.lastName : '';

            let pMethod = 'ไม่ระบุ';
            if (cash > 0 && transfer > 0) pMethod = 'เงินสด+โอนเงิน';
            else if (cash > 0) pMethod = 'เงินสด';
            else if (transfer > 0) pMethod = 'โอนเงิน';
            else if (isFinance && net === 0) pMethod = 'ผ่อนดาวน์ 0 บาท';

            let actType = 'ชำระเต็มจำนวน';
            let financeDisplayStr = undefined;
            let transactionFullRevenue = net;
            let txFinancedAmount = 0;
            const planName = warranty.package && warranty.package.plan ? warranty.package.plan : null;

            if (isFinance) {
                actType = 'ชำระงวดผ่อนด้วยไฟแนนซ์';
                const FINANCE_TOTALS = {
                    'Package 1': 699, 'Package 2': 899, 'Package 3': 1099, 'Package 4': 1299, 'Package 5': 1499,
                    'Package 6': 1699, 'Package 7': 1899, 'Package 8': 2099, 'Package 9': 2299, 'Package 10': 2499
                };
                const savedPkgRevenue = Number(warranty.package?.basePrice) || Number(warranty.package?.price) || ((planName && FINANCE_TOTALS[planName]) ? FINANCE_TOTALS[planName] : 0);
                if (savedPkgRevenue > 0) {
                    transactionFullRevenue = savedPkgRevenue;
                    txFinancedAmount = Math.max(0, transactionFullRevenue - net); // Unpaid part
                    financeDisplayStr = transactionFullRevenue.toString();
                } else {
                    transactionFullRevenue = net;
                }
            } else if (payAllRemaining) {
                actType = 'ชำระปิดยอด/จ่ายเต็ม';
                transactionFullRevenue = net;
            } else if (installmentNo) {
                actType = `ชำระค่างวดที่ ${installmentNo}`;
            }

            // ป้องกันรายการธุรกรรมซ้ำซ้อนในกรมธรรม์เดียวกัน
            try {
                if (actType === 'ชำระเต็มจำนวน') {
                    await FinanceTransaction.deleteMany({
                        policyNumber: warranty.policyNumber,
                        actionType: { $in: ['ชำระเต็มจำนวน', 'ชำระค่างวดที่ 1', 'ชำระค่างวดที่ 2', 'ชำระค่างวดที่ 3', 'ชำระปิดยอด/จ่ายเต็ม', 'ชำระงวดผ่อนด้วยไฟแนนซ์'] },
                        financeReceived: { $ne: true }
                    });
                } else if (installmentNo === 1) {
                    await FinanceTransaction.deleteMany({
                        policyNumber: warranty.policyNumber,
                        actionType: { $in: ['ชำระเต็มจำนวน', 'ชำระค่างวดที่ 1', 'ชำระงวดผ่อนด้วยไฟแนนซ์'] },
                        financeReceived: { $ne: true }
                    });
                } else if (installmentNo) {
                    await FinanceTransaction.deleteMany({
                        policyNumber: warranty.policyNumber,
                        actionType: `ชำระค่างวดที่ ${installmentNo}`,
                        financeReceived: { $ne: true }
                    });
                } else if (payAllRemaining) {
                    await FinanceTransaction.deleteMany({
                        policyNumber: warranty.policyNumber,
                        actionType: { $in: ['ชำระปิดยอด/จ่ายเต็ม', 'ชำระเต็มจำนวน'] },
                        financeReceived: { $ne: true }
                    });
                } else if (isFinance) {
                    await FinanceTransaction.deleteMany({
                        policyNumber: warranty.policyNumber,
                        actionType: { $in: ['ชำระงวดผ่อนด้วยไฟแนนซ์', 'ชำระเต็มจำนวน'] },
                        financeReceived: { $ne: true }
                    });
                }

                await FinanceTransaction.create({
                    policyNumber: warranty.policyNumber,
                    customerName: `${firstName} ${lastName}`.trim() || '-',
                    actionType: actType,
                    paymentMethod: pMethod,
                    cashReceived: cash,
                    transferAmount: transfer,
                    changeAmount: change,
                    netTotal: net,
                    fullRevenue: transactionFullRevenue,
                    financedAmount: txFinancedAmount,
                    financeDisplay: financeDisplayStr,
                    financeProvider: warranty.financeDetails?.provider || null,
                    branch: warranty.shopName || null,
                    evidenceUrl: (evidenceUrls && evidenceUrls.length > 0) ? evidenceUrls[0] : (evidenceUrl || null),
                    evidenceUrls: evidenceUrls || (evidenceUrl ? [evidenceUrl] : []),
                    recordedBy: staffName || warranty.staffName || 'System'
                });
            } catch (e) {
                console.error('Failed to create FinanceTransaction:', e);
            }
        }

        res.json({ success: true, warranty });
    } catch (err) {
        res.status(400).json({ message: err.message });
    }
});

// Customer Portal: Get Member Data, Warranties, and Claims
app.post('/api/public/customer/portal', async (req, res) => {
    try {
        const { idCard, memberId } = req.body;

        if (!idCard || !memberId) {
            return res.status(400).json({ success: false, message: 'กรุณากรอกข้อมูลให้ครบถ้วน' });
        }

        // 1. Authenticate Member
        // Search by both citizenId (idCard) and memberId
        const member = await Member.findOne({ citizenId: idCard, memberId: memberId });

        if (!member) {
            return res.status(404).json({ success: false, message: 'ไม่พบข้อมูลสมาชิก หรือข้อมูลไม่ถูกต้อง' });
        }

        // 2. Fetch Warranties for this member
        const warranties = await Warranty.aggregate([
            { $match: { memberId: memberId } },
            { $sort: { createdAt: -1 } },
            {
                $lookup: {
                    from: 'claims',
                    localField: '_id',
                    foreignField: 'warrantyId',
                    as: 'claims'
                }
            },
            {
                $addFields: {
                    'totalClaimAmount': { $sum: '$claims.totalCost' }
                }
            },
            { $project: { claims: 0 } } // Exclude claims here, we'll fetch them separately or structured differently
        ]);

        // 3. Fetch all Claims for these warranties
        // We can actually just use the lookup from step 2, but if we want a flat list of claims for the claims section:
        const warrantyIds = warranties.map(w => w._id);
        const claims = await Claim.aggregate([
            { $match: { warrantyId: { $in: warrantyIds } } },
            { $sort: { claimDate: -1 } }, // Newest claims first
            {
                $lookup: {
                    from: 'warranties',
                    localField: 'warrantyId',
                    foreignField: '_id',
                    as: 'warrantyInfo'
                }
            },
            {
                $addFields: {
                    'deviceModel': { $arrayElemAt: ['$warrantyInfo.device.model', 0] },
                    'color': { $arrayElemAt: ['$warrantyInfo.device.color', 0] }
                }
            },
            { $project: { warrantyInfo: 0 } }
        ]);

        res.json({
            success: true,
            member: member,
            warranties: warranties,
            claims: claims
        });

    } catch (err) {
        console.error('Portal Error:', err);
        res.status(500).json({ success: false, message: 'Server Error: ' + err.message });
    }
});

// Delete warranty
app.delete('/api/warranties/:id', async (req, res) => {
    try {
        const deleted = await Warranty.findByIdAndDelete(req.params.id);
        if (!deleted) return res.status(404).json({ message: 'Record not found' });

        // Clean up unpaid finance transactions for deleted warranty
        await FinanceTransaction.deleteMany({
            policyNumber: deleted.policyNumber,
            financeReceived: { $ne: true }
        });

        await recordAuditLog(req, {
            module: 'PACKAGES',
            actionType: 'DELETE',
            action: 'ลบสัญญา',
            detail: `ลบข้อมูลสัญญาเลขที่ ${deleted.policyNumber} (ลูกค้า: ${deleted.customer?.firstName || ''} ${deleted.customer?.lastName || ''}, สาขา: ${deleted.shopName || '-'})`,
            targetId: deleted.policyNumber,
            targetType: 'Warranty',
            metadata: { policyNumber: deleted.policyNumber, customer: `${deleted.customer?.firstName || ''} ${deleted.customer?.lastName || ''}`, shopName: deleted.shopName }
        });

        res.json({ success: true, message: 'Record deleted successfully' });
    } catch (err) {
        res.status(500).json({ message: err.message });
    }
});

// Force expire warranty immediately (Admin Only)
app.patch('/api/warranties/:id/force-expire', checkAdminRole, async (req, res) => {
    try {
        const { reason, staffName } = req.body || {};
        const cleanReason = String(reason || '').trim();
        if (!cleanReason) {
            return res.status(400).json({ success: false, message: 'กรุณาระบุเหตุผลที่ต้องการให้แพ็กเกจหมดอายุทันที' });
        }

        const warranty = await Warranty.findById(req.params.id);
        if (!warranty) {
            return res.status(404).json({ success: false, message: 'ไม่พบข้อมูลกรมธรรม์' });
        }

        const now = new Date();
        const currentEnd = warranty.warrantyDates?.end ? new Date(warranty.warrantyDates.end) : null;

        // Save original end date if not already force-expired or if current end date is in the future
        if (!warranty.originalEndDate || (currentEnd && currentEnd >= now)) {
            warranty.originalEndDate = currentEnd || new Date(now.getFullYear() + 1, now.getMonth(), now.getDate());
        }

        const expiredAt = new Date(now.getTime() - 1000);
        const actorName = staffName || (req.headers['x-staff-name'] ? decodeURIComponent(req.headers['x-staff-name']) : 'Admin');
        const prevEndStr = currentEnd ? currentEnd.toLocaleDateString('th-TH') : '-';
        const newEndStr = now.toLocaleDateString('th-TH');

        if (!warranty.warrantyDates) {
            warranty.warrantyDates = { start: warranty.createdAt || now, end: expiredAt };
        } else {
            warranty.warrantyDates.end = expiredAt;
        }

        warranty.forceExpired = true;
        warranty.forceExpireReason = cleanReason;
        warranty.forceExpiredBy = actorName;
        warranty.forceExpiredAt = now;

        warranty.editHistory.push({
            editedBy: actorName,
            editedAt: now,
            changes: `บังคับให้แพ็กเกจหมดอายุทันที (วันสิ้นสุดเดิม: ${prevEndStr} -> ${newEndStr}) | เหตุผล: ${cleanReason}`
        });

        await warranty.save();

        await recordAuditLog(req, {
            module: 'PACKAGES',
            actionType: 'STATUS_CHANGE',
            action: 'บังคับแพ็กเกจหมดอายุทันที',
            detail: `บังคับให้สัญญาเลขที่ ${warranty.policyNumber} (ลูกค้า: ${warranty.customer?.firstName || ''} ${warranty.customer?.lastName || ''}) หมดอายุทันที | เหตุผล: ${cleanReason}`,
            targetId: warranty.policyNumber,
            targetType: 'Warranty',
            changes: {
                before: { endDate: prevEndStr, status: 'ปกติ/กำลังคุ้มครอง', forceExpired: false },
                after: { endDate: newEndStr, status: 'หมดอายุทันที (Force Expired)', forceExpired: true, reason: cleanReason }
            }
        });

        res.json({
            success: true,
            message: 'ปรับสถานะแพ็กเกจเป็นหมดอายุทันทีเรียบร้อยแล้ว',
            data: warranty
        });
    } catch (err) {
        console.error('PATCH /api/warranties/:id/force-expire error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// Restore original warranty expiry date (Admin Only)
app.patch('/api/warranties/:id/restore-expiry', checkAdminRole, async (req, res) => {
    try {
        const { note, staffName } = req.body || {};
        const cleanNote = String(note || '').trim();

        const warranty = await Warranty.findById(req.params.id);
        if (!warranty) {
            return res.status(404).json({ success: false, message: 'ไม่พบข้อมูลกรมธรรม์' });
        }

        const now = new Date();
        let restoredEnd = warranty.originalEndDate ? new Date(warranty.originalEndDate) : null;
        if (!restoredEnd || isNaN(restoredEnd.getTime())) {
            const baseStart = warranty.warrantyDates?.start ? new Date(warranty.warrantyDates.start) : new Date(warranty.createdAt || now);
            restoredEnd = new Date(baseStart);
            restoredEnd.setFullYear(restoredEnd.getFullYear() + 1);
        }

        const actorName = staffName || (req.headers['x-staff-name'] ? decodeURIComponent(req.headers['x-staff-name']) : 'Admin');
        const prevReason = warranty.forceExpireReason || '-';
        const restoredEndStr = restoredEnd.toLocaleDateString('th-TH');

        if (!warranty.warrantyDates) {
            warranty.warrantyDates = { start: warranty.createdAt || now, end: restoredEnd };
        } else {
            warranty.warrantyDates.end = restoredEnd;
        }

        warranty.forceExpired = false;
        warranty.forceExpireReason = '';
        warranty.forceExpiredBy = '';
        warranty.forceExpiredAt = null;
        warranty.originalEndDate = null;

        const noteSuffix = cleanNote ? ` | หมายเหตุ: ${cleanNote}` : '';
        warranty.editHistory.push({
            editedBy: actorName,
            editedAt: now,
            changes: `คืนค่าวันหมดอายุเดิมของแพ็กเกจ (กลับมาสิ้นสุดวันที่: ${restoredEndStr})${noteSuffix}`
        });

        await warranty.save();

        await recordAuditLog(req, {
            module: 'PACKAGES',
            actionType: 'STATUS_CHANGE',
            action: 'คืนค่าวันหมดอายุแพ็กเกจ',
            detail: `คืนค่าวันหมดอายุเดิมของสัญญาเลขที่ ${warranty.policyNumber} (กลับมาสิ้นสุดวันที่ ${restoredEndStr})${noteSuffix}`,
            targetId: warranty.policyNumber,
            targetType: 'Warranty',
            changes: {
                before: { status: 'หมดอายุทันที (Force Expired)', previousReason: prevReason, forceExpired: true },
                after: { endDate: restoredEndStr, status: 'คืนค่าวันหมดอายุเดิม', forceExpired: false, note: cleanNote || '-' }
            }
        });

        res.json({
            success: true,
            message: 'คืนค่าวันหมดอายุเดิมเรียบร้อยแล้ว',
            data: warranty
        });
    } catch (err) {
        console.error('PATCH /api/warranties/:id/restore-expiry error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// ═══════════════════════════════════════════════════════════════════
// CLAIM API ROUTES
// ═══════════════════════════════════════════════════════════════════

// ═══════════════════════════════════════════════════════════════════
// FINANCE API ROUTES
// ═══════════════════════════════════════════════════════════════════

app.post('/api/upload/single', genericUpload.single('file'), (req, res) => {
    try {
        if (!req.file) return res.status(400).json({ message: 'No file uploaded' });
        res.json({ url: req.file.path });
    } catch (e) {
        res.status(500).json({ message: e.message });
    }
});


// ═══════════════════════════════════════════════════════════════════
// FINANCE EXPENSE API (Detailed Claim Expenses)
// ═══════════════════════════════════════════════════════════════════

app.get('/api/finance/expenses', async (req, res) => {
    try {
        const matchQuery = buildExpenseFilterMatch(req.query);

        // Convert __expenseDate to updates.date for matching
        if (matchQuery.__expenseDate) {
            matchQuery['updates.date'] = matchQuery.__expenseDate;
            delete matchQuery.__expenseDate;
        }

        let expenses = await Claim.aggregate([
            { $unwind: '$updates' },
            { $match: { 'updates.cost': { $gt: 0 } } },
            { $match: { 'updates.title': { $ne: 'ลูกค้าตกลงรับเครื่องคืนและชำระเงินส่วนต่าง' } } },
            { $match: matchQuery },
            { $sort: { 'updates.date': -1 } },
            {
                $project: {
                    _id: 0,
                    claimId: 1,
                    policyNumber: 1,
                    customerName: 1,
                    deviceModel: 1,
                    claimShopName: 1,
                    expenseDate: '$updates.date',
                    expenseTitle: '$updates.title',
                    centerName: '$updates.centerName',
                    amount: '$updates.cost'
                }
            }
        ]);

        // Add refund transactions
        const refundMatch = { actionType: 'คืนเงินชดเชยสละสิทธิ์เครื่อง' };
        if (req.query.startDate) {
            refundMatch.transactionDate = { ...(refundMatch.transactionDate || {}), $gte: new Date(req.query.startDate) };
        }
        if (req.query.endDate) {
            refundMatch.transactionDate = { ...(refundMatch.transactionDate || {}), $lte: new Date(req.query.endDate + 'T23:59:59.999Z') };
        }

        const refundTx = await FinanceTransaction.find(refundMatch).lean();
        const refundExpenses = refundTx.map(tx => ({
            claimId: '-',
            policyNumber: tx.policyNumber || '-',
            customerName: tx.customerName || '-',
            deviceModel: '-',
            claimShopName: '-',
            expenseDate: tx.transactionDate,
            expenseTitle: tx.actionType,
            centerName: '-',
            amount: Math.abs(tx.netTotal)
        }));

        expenses = [...expenses, ...refundExpenses].sort((a, b) => new Date(b.expenseDate) - new Date(a.expenseDate));

        res.json(expenses);
    } catch (err) {
        console.error('Fetch finance expenses error:', err);
        res.status(500).json({ message: err.message });
    }
});

app.get('/api/finance/expenses/summary', async (req, res) => {
    try {
        const result = await calculateTotalClaimExpense(req.query);
        res.json({ totalExpense: result.totalClaimExpense, breakdown: result });
    } catch (err) {
        console.error('Fetch finance expenses summary error:', err);
        res.status(500).json({ message: err.message });
    }
});

app.get('/api/finance/transactions', async (req, res) => {
    try {
        const transactions = await FinanceTransaction.aggregate([
            { $match: { actionType: { $ne: 'คืนเงินชดเชยสละสิทธิ์เครื่อง' }, policyNumber: { $not: /^LN-/ } } },
            { $sort: { transactionDate: -1 } },
            {
                $lookup: {
                    from: 'warranties',
                    localField: 'policyNumber',
                    foreignField: 'policyNumber',
                    as: 'warranty'
                }
            },
            {
                $addFields: {
                    packagePaymentMethod: {
                        $cond: {
                            if: {
                                $or: [
                                    { $eq: ['$actionType', 'ชำระค่าซ่อมส่วนต่าง'] },
                                    { $regexMatch: { input: { $ifNull: ['$actionType', ''] }, regex: /ส่วนต่าง/ } }
                                ]
                            },
                            then: 'ชำระค่าซ่อมส่วนต่าง',
                            else: { $arrayElemAt: ['$warranty.payment.method', 0] }
                        }
                    },
                    packagePlan: { $arrayElemAt: ['$warranty.package.plan', 0] },
                    packagePrice: { $arrayElemAt: ['$warranty.package.price', 0] },
                    packageBasePrice: { $arrayElemAt: ['$warranty.package.basePrice', 0] },
                    financeProvider: {
                        $cond: {
                            if: {
                                $or: [
                                    { $eq: ['$actionType', 'ชำระค่าซ่อมส่วนต่าง'] },
                                    { $regexMatch: { input: { $ifNull: ['$actionType', ''] }, regex: /ส่วนต่าง/ } }
                                ]
                            },
                            then: 'Easy.Care',
                            else: {
                                $ifNull: [
                                    '$financeProvider',
                                    { $arrayElemAt: ['$warranty.financeDetails.provider', 0] }
                                ]
                            }
                        }
                    }
                }
            },
            { $project: { warranty: 0 } }
        ]);
        res.json(transactions);
    } catch (err) {
        res.status(500).json({ message: err.message });
    }
});

// รับยอดไฟแนนซ์แบบกลุ่ม (Batch / Bulk Receive)
app.put('/api/finance/transactions/batch-receive', async (req, res) => {
    try {
        const { transactionIds, receivedDate, receivedAsCash, staffName } = req.body;
        if (!Array.isArray(transactionIds) || transactionIds.length === 0) {
            return res.status(400).json({ success: false, message: 'กรุณาระบุรายการที่ต้องการรับยอดอย่างน้อย 1 รายการ' });
        }

        const isCash = Boolean(receivedAsCash);
        const dateToSet = receivedDate ? new Date(receivedDate) : new Date();

        // ค้นหาเฉพาะรายการที่ยังไม่ได้รับยอด เพื่อความปลอดภัยสูงสุดและไม่แตะต้องรายการที่รับยอดแล้ว
        const pendingTxs = await FinanceTransaction.find({
            _id: { $in: transactionIds },
            financeReceived: { $ne: true }
        });

        if (pendingTxs.length === 0) {
            return res.status(400).json({ success: false, message: 'ไม่พบรายการที่รอการรับยอด หรือรายการที่เลือกถูกรับยอดไปแล้ว' });
        }

        const targetIds = pendingTxs.map(t => t._id);

        // ปรับปรุงเฉพาะฟิลด์การรับยอด โดยคงข้อมูลเดิมทุกอย่างไว้ 100%
        const updateResult = await FinanceTransaction.updateMany(
            {
                _id: { $in: targetIds },
                financeReceived: { $ne: true }
            },
            {
                $set: {
                    financeReceived: true,
                    financeReceivedDate: dateToSet,
                    receivedAsCash: isCash
                }
            }
        );

        const channelLabel = isCash ? 'Easy.Care (เข้าเงินสดยืม)' : 'Silmin (บริษัทแม่/รับชำระหนี้)';
        const totalFinancedAmount = pendingTxs.reduce((sum, tx) => sum + (tx.financedAmount || tx.netTotal || 0), 0);
        const policyList = pendingTxs.map(t => t.policyNumber).filter(Boolean).slice(0, 10).join(', ') + (pendingTxs.length > 10 ? ` และอีก ${pendingTxs.length - 10} รายการ` : '');

        await logAction(
            'Batch Receive Finance Amount',
            `บันทึกรับยอดแบบกลุ่มจากไฟแนนซ์ จำนวน ${pendingTxs.length} รายการ ยอดรวม ${totalFinancedAmount} บาท (${channelLabel}) สัญญา: [${policyList}]`,
            staffName || 'System'
        );

        res.json({
            success: true,
            receivedCount: updateResult.modifiedCount || pendingTxs.length,
            totalFinancedAmount,
            message: `รับยอดแบบกลุ่มสำเร็จ ${updateResult.modifiedCount || pendingTxs.length} รายการ`
        });
    } catch (err) {
        console.error('Batch receive finance error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

app.put('/api/finance/transactions/:id/receive', async (req, res) => {
    try {
        const { receivedDate, receivedAsCash, staffName } = req.body;
        const isCash = Boolean(receivedAsCash);
        const existingTx = await FinanceTransaction.findById(req.params.id);
        if (!existingTx) return res.status(404).json({ success: false, message: 'Transaction not found' });

        const wasReceived = existingTx.financeReceived;

        existingTx.financeReceived = true;
        existingTx.financeReceivedDate = receivedDate ? new Date(receivedDate) : new Date();
        existingTx.receivedAsCash = isCash;
        await existingTx.save();

        const channelLabel = isCash ? 'Easy.Care (เข้าเงินสดยืม)' : 'Silmin (บริษัทแม่/รับชำระหนี้)';
        const actionName = wasReceived ? 'Edit Received Finance Amount' : 'Receive Finance Amount';
        const actionDesc = wasReceived 
            ? `แก้ไขข้อมูลการรับยอดจากไฟแนนซ์ ${existingTx.financeProvider || ''} สำหรับสัญญา ${existingTx.policyNumber} จำนวน ${existingTx.financedAmount || 0} บาท (${channelLabel}) วันที่: ${receivedDate || new Date().toISOString().split('T')[0]}`
            : `บันทึกรับยอดจากไฟแนนซ์ ${existingTx.financeProvider || ''} สำหรับสัญญา ${existingTx.policyNumber} จำนวน ${existingTx.financedAmount || 0} บาท (${channelLabel})`;
        await logAction(actionName, actionDesc, staffName || 'System');

        res.json({ success: true, transaction: existingTx });
    } catch (err) {
        res.status(500).json({ success: false, message: err.message });
    }
});

app.put('/api/finance/transactions/:id/cancel-receive', async (req, res) => {
    try {
        const { staffName } = req.body;
        const tx = await FinanceTransaction.findById(req.params.id);
        if (!tx) return res.status(404).json({ success: false, message: 'Transaction not found' });

        tx.financeReceived = false;
        tx.financeReceivedDate = null;
        tx.receivedAsCash = false;
        await tx.save();

        await logAction('Cancel Received Finance Amount', `ยกเลิกการรับยอดจากไฟแนนซ์ ${tx.financeProvider || ''} สำหรับสัญญา ${tx.policyNumber} จำนวน ${tx.financedAmount || 0} บาท (เปลี่ยนสถานะกลับเป็นรอรับยอด)`, staffName || 'System');

        res.json({ success: true, transaction: tx });
    } catch (err) {
        res.status(500).json({ success: false, message: err.message });
    }
});

app.get('/api/finance/summary', async (req, res) => {
    try {
        const aggr = await FinanceTransaction.aggregate([
            { $match: { actionType: { $ne: 'คืนเงินชดเชยสละสิทธิ์เครื่อง' }, policyNumber: { $not: /^LN-/ } } },
            {
                $group: {
                    _id: null,
                    totalCashReceived: { $sum: "$cashReceived" },
                    totalChangeAmount: { $sum: "$changeAmount" },
                    totalTransferAmount: { $sum: "$transferAmount" },
                    totalRevenue: { $sum: { $ifNull: ["$fullRevenue", "$netTotal"] } },
                    totalUnpaidAmount: {
                        $sum: {
                            $cond: [
                                { $eq: ["$financeReceived", true] },
                                0,
                                { $ifNull: ["$financedAmount", 0] }
                            ]
                        }
                    },
                    totalFinanceReceivedAmount: {
                        $sum: {
                            $cond: [
                                { $eq: ["$financeReceived", true] },
                                { $ifNull: ["$financedAmount", 0] },
                                0
                            ]
                        }
                    },
                    unpaidAmountSG: {
                        $sum: {
                            $cond: [
                                { $and: [{ $eq: ["$financeReceived", false] }, { $eq: ["$financeProvider", "SG"] }] },
                                { $ifNull: ["$financedAmount", 0] },
                                0
                            ]
                        }
                    },
                    unpaidAmountTPlus: {
                        $sum: {
                            $cond: [
                                { $and: [{ $eq: ["$financeReceived", false] }, { $eq: ["$financeProvider", "T-Plus"] }] },
                                { $ifNull: ["$financedAmount", 0] },
                                0
                            ]
                        }
                    },
                    unpaidAmountThunder: {
                        $sum: {
                            $cond: [
                                { $and: [{ $eq: ["$financeReceived", false] }, { $in: ["$financeProvider", ["Thunder", "Tunder"]] }] },
                                { $ifNull: ["$financedAmount", 0] },
                                0
                            ]
                        }
                    }
                }
            }
        ]);

        // Find fallback unpaid amounts for old records missing financedAmount
        const oldFinanceRecords = await FinanceTransaction.find({
            actionType: { $ne: 'คืนเงินชดเชยสละสิทธิ์เครื่อง' },
            financedAmount: { $exists: false },
            financeDisplay: { $exists: true, $ne: null }
        }).lean();

        let oldUnpaidAmount = 0;
        let oldReceivedAmount = 0;
        oldFinanceRecords.forEach(tx => {
            let amount = 0;
            if (tx.financeDisplay && tx.financeDisplay.includes('(')) {
                const match = tx.financeDisplay.match(/\(([^)]+)\)/);
                if (match) amount = parseFloat(match[1]) || 0;
            } else if (tx.financeDisplay) {
                amount = parseFloat(tx.financeDisplay.replace(/[^0-9.]/g, '')) || 0;
            }

            if (tx.financeReceived === true) {
                oldReceivedAmount += amount;
            } else {
                oldUnpaidAmount += amount;
            }
        });

        if (aggr && aggr.length > 0) {
            const data = aggr[0];
            const netCash = (data.totalCashReceived || 0) - (data.totalChangeAmount || 0);
            res.json({
                totalCash: netCash,
                totalTransfer: data.totalTransferAmount || 0,
                totalRevenue: data.totalRevenue || 0,
                totalChange: data.totalChangeAmount || 0,
                totalUnpaidAmount: (data.totalUnpaidAmount || 0) + oldUnpaidAmount,
                totalFinanceReceivedAmount: (data.totalFinanceReceivedAmount || 0) + oldReceivedAmount,
                unpaidAmountSG: data.unpaidAmountSG || 0,
                unpaidAmountTPlus: data.unpaidAmountTPlus || 0
            });
        } else {
            res.json({ 
                totalCash: 0, 
                totalTransfer: 0, 
                totalRevenue: 0, 
                totalChange: 0, 
                totalUnpaidAmount: oldUnpaidAmount, 
                totalFinanceReceivedAmount: oldReceivedAmount,
                unpaidAmountSG: 0,
                unpaidAmountTPlus: 0
            });
        }
    } catch (err) {
        res.status(500).json({ message: err.message });
    }
});

function parseBoolQuery(v) {
    if (v === true) return true;
    const s = String(v || '').toLowerCase();
    return s === '1' || s === 'true' || s === 'yes' || s === 'y';
}

function toDateOnlyStr(d) {
    return d.toISOString().split('T')[0];
}

function calcPrevPeriod({ startDate, endDate }) {
    if (!startDate || !endDate) return null;
    const s = new Date(String(startDate));
    const e = new Date(String(endDate));
    if (Number.isNaN(s.getTime()) || Number.isNaN(e.getTime())) return null;

    const sDay = new Date(s.getFullYear(), s.getMonth(), s.getDate());
    const eDay = new Date(e.getFullYear(), e.getMonth(), e.getDate());
    const diffDays = Math.floor((eDay - sDay) / (1000 * 60 * 60 * 24));
    const prevEnd = new Date(sDay);
    prevEnd.setDate(prevEnd.getDate() - 1);
    const prevStart = new Date(prevEnd);
    prevStart.setDate(prevStart.getDate() - diffDays);
    return { startDate: toDateOnlyStr(prevStart), endDate: toDateOnlyStr(prevEnd) };
}

function calcDelta(current, previous) {
    const c = Number(current || 0);
    const p = Number(previous || 0);
    const delta = c - p;
    const pct = p === 0 ? null : (delta / p) * 100;
    return { current: c, previous: p, delta, pctChange: pct };
}

function calcRunRate({ startDate, endDate, kpis }) {
    if (!startDate || !endDate || !kpis) return null;
    const s = new Date(String(startDate));
    const e = new Date(String(endDate));
    if (Number.isNaN(s.getTime()) || Number.isNaN(e.getTime())) return null;

    const sDay = new Date(s.getFullYear(), s.getMonth(), s.getDate());
    const eDay = new Date(e.getFullYear(), e.getMonth(), e.getDate());
    const days = Math.floor((eDay - sDay) / (1000 * 60 * 60 * 24)) + 1;
    if (days <= 0) return null;

    const totalIncome = Number(kpis.totalIncome || 0);
    const totalExpense = Number(kpis.totalExpense || 0);
    const netProfit = Number(kpis.netProfit || 0);

    const avgIncomePerDay = totalIncome / days;
    const avgExpensePerDay = totalExpense / days;
    const avgNetProfitPerDay = netProfit / days;

    // If the selected period is within a calendar month, project to month end.
    let projectedDays = days;
    if (sDay.getFullYear() === eDay.getFullYear() && sDay.getMonth() === eDay.getMonth()) {
        const monthEnd = new Date(sDay.getFullYear(), sDay.getMonth() + 1, 0);
        projectedDays = Math.floor((monthEnd - sDay) / (1000 * 60 * 60 * 24)) + 1;
    }

    return {
        days,
        projectedDays,
        avgPerDay: {
            income: avgIncomePerDay,
            expense: avgExpensePerDay,
            netProfit: avgNetProfitPerDay
        },
        projected: {
            income: avgIncomePerDay * projectedDays,
            expense: avgExpensePerDay * projectedDays,
            netProfit: avgNetProfitPerDay * projectedDays
        }
    };
}

async function buildProfitStatementData({ startDate, endDate, includeCompare = false, includeRunRate = false }) {
    const rangeMatchTx = {};
    if (startDate) {
        rangeMatchTx.transactionDate = { ...(rangeMatchTx.transactionDate || {}), $gte: new Date(String(startDate)) };
    }
    if (endDate) {
        rangeMatchTx.transactionDate = { ...(rangeMatchTx.transactionDate || {}), $lte: new Date(String(endDate) + 'T23:59:59.999Z') };
    }

    const rangeMatchClaimUpdate = {};
    if (startDate) {
        rangeMatchClaimUpdate['updates.date'] = { ...(rangeMatchClaimUpdate['updates.date'] || {}), $gte: new Date(String(startDate)) };
    }
    if (endDate) {
        rangeMatchClaimUpdate['updates.date'] = { ...(rangeMatchClaimUpdate['updates.date'] || {}), $lte: new Date(String(endDate) + 'T23:59:59.999Z') };
    }

    const rangeMatchClaimTotal = {};
    if (startDate) {
        rangeMatchClaimTotal.claimDate = { ...(rangeMatchClaimTotal.claimDate || {}), $gte: new Date(String(startDate)) };
    }
    if (endDate) {
        rangeMatchClaimTotal.claimDate = { ...(rangeMatchClaimTotal.claimDate || {}), $lte: new Date(String(endDate) + 'T23:59:59.999Z') };
    }

    const rangeMatchAdmin = {};
    if (startDate) {
        rangeMatchAdmin.expenseDate = { ...(rangeMatchAdmin.expenseDate || {}), $gte: new Date(String(startDate)) };
    }
    if (endDate) {
        rangeMatchAdmin.expenseDate = { ...(rangeMatchAdmin.expenseDate || {}), $lte: new Date(String(endDate) + 'T23:59:59.999Z') };
    }

    const rangeMatchManual = {};
    if (startDate) {
        rangeMatchManual.expenseDate = { ...(rangeMatchManual.expenseDate || {}), $gte: new Date(String(startDate)) };
    }
    if (endDate) {
        rangeMatchManual.expenseDate = { ...(rangeMatchManual.expenseDate || {}), $lte: new Date(String(endDate) + 'T23:59:59.999Z') };
    }

    // Date range for Warranty marketing analytics (based on warrantyDates.start)
    const rangeMatchWarranty = {};
    if (startDate) {
        rangeMatchWarranty['warrantyDates.start'] = { ...(rangeMatchWarranty['warrantyDates.start'] || {}), $gte: new Date(String(startDate)) };
    }
    if (endDate) {
        rangeMatchWarranty['warrantyDates.start'] = { ...(rangeMatchWarranty['warrantyDates.start'] || {}), $lte: new Date(String(endDate) + 'T23:59:59.999Z') };
    }

    const refundMatch = { ...rangeMatchTx, actionType: 'คืนเงินชดเชยสละสิทธิ์เครื่อง' };
    const incomeMatch = { ...rangeMatchTx, actionType: { $ne: 'คืนเงินชดเชยสละสิทธิ์เครื่อง' }, policyNumber: { $not: /^LN-/ } };

    const [incomeAgg, incomeActionAgg, refundAgg, claimCostAgg, adminAgg, manualAgg, incomeTrend, refundTrend, claimTrend, adminTrend, manualTrend, marketingAnalytics, totalApprovedWarranties] = await Promise.all([
            FinanceTransaction.aggregate([
                { $match: incomeMatch },
                {
                    $addFields: {
                        __incomeAmount: { $ifNull: ['$fullRevenue', '$netTotal'] },
                        __paymentMethod: { $ifNull: ['$paymentMethod', 'ไม่ระบุ'] }
                    }
                },
                {
                    $group: {
                        _id: '$__paymentMethod',
                        amount: { $sum: '$__incomeAmount' },
                        count: { $sum: 1 }
                    }
                },
                { $sort: { amount: -1 } }
            ]),
            FinanceTransaction.aggregate([
                { $match: incomeMatch },
                {
                    $addFields: {
                        __incomeAmount: { $ifNull: ['$fullRevenue', '$netTotal'] },
                        __actionGroup: {
                            $switch: {
                                branches: [
                                    { case: { $eq: ['$actionType', 'ชำระเต็มจำนวน'] }, then: 'ชำระเต็มจำนวน' },
                                    { case: { $eq: ['$actionType', 'ชำระงวดผ่อนด้วยไฟแนนซ์'] }, then: 'ชำระงวดผ่อนด้วยไฟแนนซ์' },
                                    { case: { $or: [{ $regexMatch: { input: { $ifNull: ['$actionType', ''] }, regex: /ชำระค่างวดที่/ } }, { $eq: ['$actionType', 'ชำระปิดยอด/จ่ายเต็ม'] }] }, then: 'แบ่งชำระ 3 งวด / ปิดยอด' },
                                    { case: { $or: [{ $eq: ['$actionType', 'ชำระค่าซ่อมส่วนต่าง'] }, { $regexMatch: { input: { $ifNull: ['$actionType', ''] }, regex: /ส่วนต่าง/ } }] }, then: 'ชำระค่าซ่อมส่วนต่าง' }
                                ],
                                default: { $ifNull: ['$actionType', 'อื่นๆ'] }
                            }
                        }
                    }
                },
                {
                    $facet: {
                        byActionGroup: [
                            {
                                $group: {
                                    _id: '$__actionGroup',
                                    amount: { $sum: '$__incomeAmount' },
                                    count: { $sum: 1 }
                                }
                            },
                            { $sort: { amount: -1 } }
                        ],
                        financeStatus: [
                            { $match: { actionType: 'ชำระงวดผ่อนด้วยไฟแนนซ์' } },
                            {
                                $group: {
                                    _id: { $cond: [{ $eq: ['$financeReceived', true] }, 'received', 'pending'] },
                                    amount: { $sum: '$__incomeAmount' },
                                    count: { $sum: 1 }
                                }
                            }
                        ]
                    }
                }
            ]),
            FinanceTransaction.aggregate([
                { $match: refundMatch },
                {
                    $addFields: {
                        __paidAmount: {
                            $reduce: {
                                input: { $ifNull: ['$expensePayments', []] },
                                initialValue: 0,
                                in: { $add: ['$$value', { $ifNull: ['$$this.amount', 0] }] }
                            }
                        }
                    }
                },
                { $match: { __paidAmount: { $gt: 0 } } },
                {
                    $group: {
                        _id: null,
                        totalRefund: { $sum: '$__paidAmount' },
                        count: { $sum: 1 }
                    }
                }
            ]),
            Claim.aggregate([
                {
                    $project: {
                        claimDate: 1,
                        totalCost: 1,
                        status: 1,
                        updates: 1
                    }
                },
                {
                    $facet: {
                        updateCosts: [
                            { $unwind: { path: '$updates', preserveNullAndEmptyArrays: false } },
                            { $match: { 'updates.cost': { $gt: 0 } } },
                            { $match: { 'updates.title': { $ne: 'ลูกค้าตกลงรับเครื่องคืนและชำระเงินส่วนต่าง' } } },
                            { $match: { $or: [{ 'updates.title': { $not: /\(เกินวงเงิน\)/ } }, { status: { $ne: 'ลูกค้าสละสิทธิ์เครื่อง' } }] } },
                            ...(Object.keys(rangeMatchClaimUpdate).length > 0 ? [{ $match: rangeMatchClaimUpdate }] : []),
                            {
                                $addFields: {
                                    __paidAmount: {
                                        $reduce: {
                                            input: { $ifNull: ['$updates.payments', []] },
                                            initialValue: 0,
                                            in: { $add: ['$$value', { $ifNull: ['$$this.amount', 0] }] }
                                        }
                                    }
                                }
                            },
                            { $match: { __paidAmount: { $gt: 0 } } },
                            { $group: { _id: null, total: { $sum: '$__paidAmount' }, count: { $sum: 1 } } }
                        ]
                    }
                },
                {
                    $project: {
                        total: {
                            $ifNull: [{ $arrayElemAt: ['$updateCosts.total', 0] }, 0]
                        },
                        count: {
                            $ifNull: [{ $arrayElemAt: ['$updateCosts.count', 0] }, 0]
                        }
                    }
                }
            ]),
            AdminExpense.aggregate([
                ...(Object.keys(rangeMatchAdmin).length > 0 ? [{ $match: rangeMatchAdmin }] : []),
                {
                    $group: {
                        _id: { $ifNull: ['$category', 'ไม่ระบุ'] },
                        amount: { $sum: '$amount' },
                        count: { $sum: 1 }
                    }
                },
                { $sort: { amount: -1 } }
            ]),
            ManualExpense.aggregate([
                ...(Object.keys(rangeMatchManual).length > 0 ? [{ $match: rangeMatchManual }] : []),
                { $group: { _id: null, totalManual: { $sum: '$amount' }, count: { $sum: 1 } } }
            ]),
            FinanceTransaction.aggregate([
                { $match: incomeMatch },
                {
                    $addFields: {
                        __bucket: { $dateToString: { format: '%Y-%m', date: '$transactionDate' } },
                        __incomeAmount: { $ifNull: ['$fullRevenue', '$netTotal'] }
                    }
                },
                { $group: { _id: '$__bucket', income: { $sum: '$__incomeAmount' } } },
                { $sort: { _id: 1 } }
            ]),
            FinanceTransaction.aggregate([
                { $match: refundMatch },
                {
                    $addFields: {
                        __bucket: { $dateToString: { format: '%Y-%m', date: '$transactionDate' } },
                        __paidAmount: {
                            $reduce: {
                                input: { $ifNull: ['$expensePayments', []] },
                                initialValue: 0,
                                in: { $add: ['$$value', { $ifNull: ['$$this.amount', 0] }] }
                            }
                        }
                    }
                },
                { $match: { __paidAmount: { $gt: 0 } } },
                { $group: { _id: '$__bucket', refund: { $sum: '$__paidAmount' } } },
                { $sort: { _id: 1 } }
            ]),
            Claim.aggregate([
                { $project: { claimDate: 1, totalCost: 1, status: 1, updates: 1 } },
                { $unwind: { path: '$updates', preserveNullAndEmptyArrays: false } },
                { $match: { 'updates.cost': { $gt: 0 } } },
                { $match: { 'updates.title': { $ne: 'ลูกค้าตกลงรับเครื่องคืนและชำระเงินส่วนต่าง' } } },
                { $match: { $or: [{ 'updates.title': { $not: /\(เกินวงเงิน\)/ } }, { status: { $ne: 'ลูกค้าสละสิทธิ์เครื่อง' } }] } },
                ...(Object.keys(rangeMatchClaimUpdate).length > 0 ? [{ $match: rangeMatchClaimUpdate }] : []),
                {
                    $addFields: {
                        __bucket: { $dateToString: { format: '%Y-%m', date: '$updates.date' } },
                        __paidAmount: {
                            $reduce: {
                                input: { $ifNull: ['$updates.payments', []] },
                                initialValue: 0,
                                in: { $add: ['$$value', { $ifNull: ['$$this.amount', 0] }] }
                            }
                        }
                    }
                },
                { $match: { __paidAmount: { $gt: 0 } } },
                { $group: { _id: '$__bucket', claim: { $sum: '$__paidAmount' } } },
                { $sort: { _id: 1 } }
            ]),
            AdminExpense.aggregate([
                ...(Object.keys(rangeMatchAdmin).length > 0 ? [{ $match: rangeMatchAdmin }] : []),
                {
                    $addFields: {
                        __bucket: { $dateToString: { format: '%Y-%m', date: '$expenseDate' } },
                        __amount: { $ifNull: ['$amount', 0] }
                    }
                },
                { $group: { _id: '$__bucket', admin: { $sum: '$__amount' } } },
                { $sort: { _id: 1 } }
            ]),
            ManualExpense.aggregate([
                ...(Object.keys(rangeMatchManual).length > 0 ? [{ $match: rangeMatchManual }] : []),
                {
                    $addFields: {
                        __bucket: { $dateToString: { format: '%Y-%m', date: '$expenseDate' } },
                        __amount: { $ifNull: ['$amount', 0] }
                    }
                },
                { $group: { _id: '$__bucket', manual: { $sum: '$__amount' } } },
                { $sort: { _id: 1 } }
            ]),
            // Marketing Analytics & Approved Contracts Breakdown: Device condition, top models, package sales, payment methods & approval status
            Warranty.aggregate([
                ...(Object.keys(rangeMatchWarranty).length > 0 ? [{ $match: rangeMatchWarranty }] : []),
                {
                    $facet: {
                        deviceConditionStats: [
                            {
                                $group: {
                                    _id: '$device.deviceCondition',
                                    count: { $sum: 1 }
                                }
                            },
                            { $sort: { count: -1 } }
                        ],
                        topModels: [
                            {
                                $group: {
                                    _id: '$device.model',
                                    count: { $sum: 1 }
                                }
                            },
                            { $sort: { count: -1 } },
                            { $limit: 5 }
                        ],
                        packageSales: [
                            {
                                $group: {
                                    _id: '$package.plan',
                                    count: { $sum: 1 },
                                    totalRevenue: { $sum: '$package.price' }
                                }
                            },
                            { $sort: { totalRevenue: -1 } }
                        ],
                        approvedByPaymentMethod: [
                            { $match: { approvalStatus: { $in: ['approved', 'Approved_Unpaid', 'Approved_Paid'] } } },
                            {
                                $group: {
                                    _id: { $ifNull: ['$payment.method', 'Full Payment'] },
                                    count: { $sum: 1 },
                                    totalRevenue: { $sum: { $ifNull: ['$package.price', 0] } }
                                }
                            },
                            { $sort: { count: -1 } }
                        ],
                        approvedByPaymentStatus: [
                            { $match: { approvalStatus: { $in: ['approved', 'Approved_Unpaid', 'Approved_Paid'] } } },
                            {
                                $group: {
                                    _id: {
                                        $cond: [
                                            { $or: [{ $eq: ['$payment.status', 'Paid'] }, { $eq: ['$approvalStatus', 'Approved_Paid'] }] },
                                            'paid',
                                            'unpaid'
                                        ]
                                    },
                                    count: { $sum: 1 },
                                    totalRevenue: { $sum: { $ifNull: ['$package.price', 0] } }
                                }
                            }
                        ],
                        approvalStatusCounts: [
                            {
                                $group: {
                                    _id: { $ifNull: ['$approvalStatus', 'approved'] },
                                    count: { $sum: 1 }
                                }
                            }
                        ]
                    }
                }
            ]),
            Warranty.countDocuments({
                ...rangeMatchWarranty,
                approvalStatus: { $in: ['approved', 'Approved_Unpaid', 'Approved_Paid'] }
            })
        ]);

        const totalIncome = (Array.isArray(incomeAgg) ? incomeAgg : []).reduce((s, r) => s + Number(r.amount || 0), 0);
        const totalIncomeCount = (Array.isArray(incomeAgg) ? incomeAgg : []).reduce((s, r) => s + Number(r.count || 0), 0);
        const totalRefund = (refundAgg && refundAgg[0]) ? Math.abs(Number(refundAgg[0].totalRefund || 0)) : 0;
        const totalRefundCount = (refundAgg && refundAgg[0]) ? Number(refundAgg[0].count || 0) : 0;
        const totalClaimCost = (claimCostAgg && claimCostAgg[0]) ? Number(claimCostAgg[0].total || 0) : 0;
        const totalClaimCostCount = (claimCostAgg && claimCostAgg[0]) ? Number(claimCostAgg[0].count || 0) : 0;
        const totalManualExpense = (manualAgg && manualAgg[0]) ? Number(manualAgg[0].totalManual || 0) : 0;
        const totalManualExpenseCount = (manualAgg && manualAgg[0]) ? Number(manualAgg[0].count || 0) : 0;
        const totalAdminExpense = (Array.isArray(adminAgg) ? adminAgg : []).reduce((s, r) => s + Number(r.amount || 0), 0);
        const totalAdminExpenseCount = (Array.isArray(adminAgg) ? adminAgg : []).reduce((s, r) => s + Number(r.count || 0), 0);
        const totalExpense = totalRefund + totalClaimCost + totalManualExpense + totalAdminExpense;
        const totalExpenseCount = totalRefundCount + totalClaimCostCount + totalManualExpenseCount + totalAdminExpenseCount;
        const netProfit = totalIncome - totalExpense;
        const profitMarginPct = totalIncome > 0 ? (netProfit / totalIncome) * 100 : 0;

        const incomeActionData = (incomeActionAgg && incomeActionAgg[0]) || {};
        const incomeByActionGroup = (Array.isArray(incomeActionData.byActionGroup) ? incomeActionData.byActionGroup : []).map(r => ({
            actionGroup: r._id || 'อื่นๆ',
            amount: Number(r.amount || 0),
            count: Number(r.count || 0)
        }));
        const financeStatusRows = Array.isArray(incomeActionData.financeStatus) ? incomeActionData.financeStatus : [];
        const financeReceivedObj = financeStatusRows.find(r => r._id === 'received') || { amount: 0, count: 0 };
        const financePendingObj = financeStatusRows.find(r => r._id === 'pending') || { amount: 0, count: 0 };

        // Process marketing analytics data
        const marketingData = (marketingAnalytics && marketingAnalytics[0]) || {};
        const deviceConditionStats = (Array.isArray(marketingData.deviceConditionStats) ? marketingData.deviceConditionStats : []).map(r => ({
            condition: r._id || 'ไม่ระบุ',
            count: Number(r.count || 0)
        }));
        const topModels = (Array.isArray(marketingData.topModels) ? marketingData.topModels : []).map(r => ({
            model: r._id || 'ไม่ระบุ',
            count: Number(r.count || 0)
        }));
        const packageSales = (Array.isArray(marketingData.packageSales) ? marketingData.packageSales : []).map(r => ({
            package: r._id || 'ไม่ระบุ',
            count: Number(r.count || 0),
            revenue: Number(r.totalRevenue || 0)
        }));
        const approvedByPaymentMethod = (Array.isArray(marketingData.approvedByPaymentMethod) ? marketingData.approvedByPaymentMethod : []).map(r => ({
            method: r._id || 'Full Payment',
            count: Number(r.count || 0),
            revenue: Number(r.totalRevenue || 0)
        }));
        const approvedStatusRows = Array.isArray(marketingData.approvedByPaymentStatus) ? marketingData.approvedByPaymentStatus : [];
        const approvedPaidRow = approvedStatusRows.find(r => r._id === 'paid') || { count: 0, totalRevenue: 0 };
        const approvedUnpaidRow = approvedStatusRows.find(r => r._id === 'unpaid') || { count: 0, totalRevenue: 0 };
        const approvalStatusCounts = (Array.isArray(marketingData.approvalStatusCounts) ? marketingData.approvalStatusCounts : []).reduce((acc, r) => {
            acc[r._id || 'approved'] = Number(r.count || 0);
            return acc;
        }, {});

        const trendMap = new Map();
        function upsert(bucket, patch) {
            const prev = trendMap.get(bucket) || { bucket, income: 0, claimCost: 0, adminExpense: 0, refund: 0 };
            trendMap.set(bucket, { ...prev, ...patch });
        }

        (Array.isArray(incomeTrend) ? incomeTrend : []).forEach(r => upsert(r._id, { income: Number(r.income || 0) }));
        (Array.isArray(claimTrend) ? claimTrend : []).forEach(r => upsert(r._id, { claimCost: Number(r.claim || 0) }));
        (Array.isArray(manualTrend) ? manualTrend : []).forEach(r => upsert(r._id, { claimCost: (Number((trendMap.get(r._id) || {}).claimCost || 0) + Number(r.manual || 0)) }));
        (Array.isArray(adminTrend) ? adminTrend : []).forEach(r => upsert(r._id, { adminExpense: Number(r.admin || 0) }));
        (Array.isArray(refundTrend) ? refundTrend : []).forEach(r => upsert(r._id, { refund: Number(r.refund || 0) }));

        const trend = Array.from(trendMap.values())
            .sort((a, b) => String(a.bucket).localeCompare(String(b.bucket)))
            .map(r => {
                const expenses = Number(r.claimCost || 0) + Number(r.adminExpense || 0) + Number(r.refund || 0);
                const np = Number(r.income || 0) - expenses;
                return {
                    bucket: r.bucket,
                    label: r.bucket,
                    income: Number(r.income || 0),
                    expenses,
                    netProfit: np,
                    claimCost: Number(r.claimCost || 0),
                    adminExpense: Number(r.adminExpense || 0),
                    refund: Number(r.refund || 0)
                };
            });

    const payload = {
        period: { startDate: startDate || '', endDate: endDate || '' },
        kpis: {
            totalIncome,
            totalIncomeCount,
            totalExpense,
            totalExpenseCount,
            totalClaimCost: totalClaimCost + totalManualExpense + totalRefund,
            totalAdminExpense,
            totalAdminExpenseCount,
            netProfit,
            profitMarginPct,
            totalApprovedWarranties
        },
        incomeByMethod: (Array.isArray(incomeAgg) ? incomeAgg : []).map(r => ({
            method: r._id || 'ไม่ระบุ',
            amount: Number(r.amount || 0),
            count: Number(r.count || 0)
        })),
        incomeBreakdown: {
            totalIncome,
            totalIncomeCount,
            byActionGroup: incomeByActionGroup,
            financeStatus: {
                receivedAmount: Number(financeReceivedObj.amount || 0),
                receivedCount: Number(financeReceivedObj.count || 0),
                pendingAmount: Number(financePendingObj.amount || 0),
                pendingCount: Number(financePendingObj.count || 0)
            }
        },
        contractsBreakdown: {
            totalApproved: totalApprovedWarranties,
            paidCount: Number(approvedPaidRow.count || 0),
            paidRevenue: Number(approvedPaidRow.totalRevenue || 0),
            unpaidCount: Number(approvedUnpaidRow.count || 0),
            unpaidRevenue: Number(approvedUnpaidRow.totalRevenue || 0),
            byPaymentMethod: approvedByPaymentMethod,
            pendingApprovalCount: Number(approvalStatusCounts.pending || 0),
            needsCorrectionCount: Number(approvalStatusCounts.needs_correction || 0),
            rejectedCount: Number(approvalStatusCounts.rejected || 0)
        },
        adminExpenseByCategory: (Array.isArray(adminAgg) ? adminAgg : []).map(r => ({
            category: r._id || 'ไม่ระบุ',
            amount: Number(r.amount || 0),
            count: Number(r.count || 0)
        })),
        expenseSummary: {
            claimCost: totalClaimCost + totalManualExpense,
            directClaimCost: totalClaimCost,
            directClaimCostCount: totalClaimCostCount,
            manualExpense: totalManualExpense,
            manualExpenseCount: totalManualExpenseCount,
            refundCost: totalRefund,
            refundCount: totalRefundCount,
            adminExpense: totalAdminExpense,
            adminExpenseCount: totalAdminExpenseCount,
            totalExpense,
            totalExpenseCount
        },
        trend,
        marketingAnalytics: {
            deviceConditionStats,
            topModels,
            packageSales
        },
        statement: {
            incomeLines: (Array.isArray(incomeAgg) ? incomeAgg : []).map(r => ({ label: r._id || 'ไม่ระบุ', amount: Number(r.amount || 0) })),
            expenseLines: [
                { label: 'ต้นทุนเคลม (ซ่อม/ดำเนินการ)', amount: totalClaimCost },
                ...(totalRefund > 0 ? [{ label: 'คืนเงินชดเชยสละสิทธิ์เครื่อง', amount: totalRefund }] : []),
                { label: 'รายจ่ายเคลม (บันทึกเอง)', amount: totalManualExpense },
                { label: 'รายจ่ายบริหาร', amount: totalAdminExpense }
            ],
            totals: {
                totalIncome,
                totalExpense,
                netProfit,
                profitMarginPct
            }
        }
    };

    if (includeRunRate) {
        payload.runRate = calcRunRate({ startDate, endDate, kpis: payload.kpis });
    }

    if (includeCompare) {
        const prev = calcPrevPeriod({ startDate, endDate });
        if (prev && prev.startDate && prev.endDate) {
            const prevData = await buildProfitStatementData({ startDate: prev.startDate, endDate: prev.endDate, includeCompare: false, includeRunRate: false });
            payload.compare = {
                period: prev,
                kpis: prevData.kpis || {}
            };
            payload.deltas = {
                totalIncome: calcDelta(payload.kpis.totalIncome, payload.compare.kpis.totalIncome),
                totalExpense: calcDelta(payload.kpis.totalExpense, payload.compare.kpis.totalExpense),
                netProfit: calcDelta(payload.kpis.netProfit, payload.compare.kpis.netProfit),
                profitMarginPct: calcDelta(payload.kpis.profitMarginPct, payload.compare.kpis.profitMarginPct)
            };
        }
    }

    return payload;
}

app.get('/api/profit-statement', async (req, res) => {
    try {
        const { startDate, endDate } = req.query || {};
        const includeCompare = parseBoolQuery((req.query || {}).compare);
        const includeRunRate = parseBoolQuery((req.query || {}).runRate);
        const data = await buildProfitStatementData({ startDate, endDate, includeCompare, includeRunRate });
        res.json(data);
    } catch (err) {
        console.error('GET /api/profit-statement error:', err);
        res.status(500).json({ message: err.message });
    }
});

app.get('/api/profit-statement/export/excel', async (req, res) => {
    try {
        const { startDate, endDate } = req.query || {};
        const data = await buildProfitStatementData({ startDate, endDate });

        const workbook = new ExcelJS.Workbook();
        workbook.creator = 'EasyCare';
        workbook.created = new Date();

        const ws = workbook.addWorksheet('Net Profit Statement');
        ws.columns = [
            { header: 'หมวดหมู่', key: 'group', width: 22 },
            { header: 'รายการ', key: 'label', width: 34 },
            { header: 'จำนวนเงิน', key: 'amount', width: 16 }
        ];
        ws.getRow(1).font = { bold: true };

        const startLabel = (data && data.period && data.period.startDate) ? data.period.startDate : '';
        const endLabel = (data && data.period && data.period.endDate) ? data.period.endDate : '';
        ws.addRow({ group: 'ช่วงเวลา', label: `${startLabel || '-'} ถึง ${endLabel || '-'}`, amount: '' });
        ws.addRow({ group: '', label: '', amount: '' });

        // Income
        ws.addRow({ group: 'รายรับ', label: 'รายรับ', amount: '' });
        ws.addRow({ group: 'รายรับ', label: 'รายรับจากการบริการ', amount: Number(data.kpis.totalIncome || 0) });
        ws.addRow({ group: '', label: '', amount: '' });

        // Expenses
        ws.addRow({ group: 'รายจ่าย', label: 'รายจ่าย', amount: '' });
        for (const r of (data.statement.expenseLines || [])) {
            if (r.label === 'รายจ่ายบริหาร' && Array.isArray(data.adminExpenseByCategory) && data.adminExpenseByCategory.length > 0) {
                for (const cat of data.adminExpenseByCategory) {
                    ws.addRow({ group: 'รายจ่าย', label: `  - ${cat.category || 'ไม่ระบุ'}`, amount: -Math.abs(Number(cat.amount || 0)) });
                }
                ws.addRow({ group: 'รายจ่าย', label: 'รวมรายจ่ายบริหาร', amount: -Math.abs(Number(r.amount || 0)) });
            } else {
                ws.addRow({ group: 'รายจ่าย', label: r.label, amount: -Math.abs(Number(r.amount || 0)) });
            }
        }
        ws.addRow({ group: 'รายจ่าย', label: 'รายจ่ายรวม', amount: -Math.abs(Number(data.kpis.totalExpense || 0)) });
        ws.addRow({ group: '', label: '', amount: '' });

        // Net
        ws.addRow({ group: 'สรุป', label: 'กำไรสุทธิ (Net Profit)', amount: Number(data.kpis.netProfit || 0) });
        ws.addRow({ group: 'สรุป', label: 'อัตรากำไร (Profit Margin %)', amount: Number(data.kpis.profitMarginPct || 0) });

        ws.getColumn('amount').numFmt = '#,##0.00';

        const safeStart = startDate ? String(startDate) : 'all';
        const safeEnd = endDate ? String(endDate) : 'all';
        const fileName = `net_profit_statement_${safeStart}_${safeEnd}.xlsx`;

        res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
        res.setHeader('Content-Disposition', `attachment; filename="${fileName}"`);
        await workbook.xlsx.write(res);
        res.end();
    } catch (err) {
        console.error('GET /api/profit-statement/export/excel error:', err);
        res.status(500).json({ message: err.message });
    }
});

app.get('/api/finance/export/excel', async (req, res) => {
    try {
        const { startDate, endDate, fields, includeSummary, paymentMethod, financeProvider, search, shopName, paymentType, financeReceived, receivedAsCash } = req.query || {};

        const match = { actionType: { $ne: 'คืนเงินชดเชยสละสิทธิ์เครื่อง' }, policyNumber: { $not: /^LN-/ } };
        if (startDate) {
            match.transactionDate = { ...(match.transactionDate || {}), $gte: new Date(String(startDate)) };
        }
        if (endDate) {
            match.transactionDate = { ...(match.transactionDate || {}), $lte: new Date(String(endDate) + 'T23:59:59.999Z') };
        }
        if (paymentMethod && String(paymentMethod) !== 'all') {
            match.paymentMethod = String(paymentMethod);
        }
        if (shopName && String(shopName) !== 'all') {
            match.branch = String(shopName);
        }
        if (financeReceived !== undefined && String(financeReceived) !== '' && String(financeReceived) !== 'all') {
            if (String(financeReceived) === 'true') {
                match.financeReceived = true;
            } else if (String(financeReceived) === 'false') {
                match.financeReceived = { $ne: true };
            }
        }
        if (receivedAsCash !== undefined && String(receivedAsCash) !== '' && String(receivedAsCash) !== 'all') {
            match.receivedAsCash = (String(receivedAsCash) === 'true');
        }
        if (search && String(search).trim() !== '') {
            const sRegex = new RegExp(String(search).trim().replace(/[.*+?^${}()|[\]\\]/g, '\\$&'), 'i');
            match.$or = [
                { customerName: { $regex: sRegex } },
                { policyNumber: { $regex: sRegex } }
            ];
        }

        const selectedFields = String(fields || '')
            .split(',')
            .map(s => String(s || '').trim())
            .filter(Boolean);

        const fieldMeta = {
            transactionDate: { header: 'วันที่ทำรายการ', width: 22 },
            financeReceivedDate: { header: 'วันที่รับเงินจริง', width: 20 },
            actionType: { header: 'ประเภทรายการ', width: 18 },
            policyNumber: { header: 'เลขที่สัญญา', width: 16 },
            customerName: { header: 'ชื่อลูกค้า', width: 20 },
            financeProvider: { header: 'บริษัทจัดไฟแนนซ์', width: 18 },
            branch: { header: 'ร้านค้า/สาขา', width: 20 },
            paymentMethod: { header: 'วิธีชำระ', width: 16 },
            cashReceived: { header: 'รับเงินสด', width: 14 },
            transferAmount: { header: 'เงินโอน', width: 14 },
            changeAmount: { header: 'เงินทอน', width: 14 },
            netTotal: { header: 'ยอดสุทธิ', width: 14 },
            financedAmount: { header: 'ยอดไฟแนนซ์', width: 16 },
            receivedAsCash: { header: 'ช่องทางรับเงิน', width: 20 },
            evidenceUrl: { header: 'หลักฐาน', width: 28 },
            recordedBy: { header: 'ผู้ทำรายการ', width: 18 }
        };

        const defaultFieldOrder = [
            'transactionDate',
            'actionType',
            'policyNumber',
            'customerName',
            'financeProvider',
            'branch',
            'paymentMethod',
            'cashReceived',
            'transferAmount',
            'changeAmount',
            'netTotal',
            'evidenceUrl',
            'recordedBy'
        ];

        const finalFields = (selectedFields.length > 0 ? selectedFields : defaultFieldOrder)
            .filter(f => Object.prototype.hasOwnProperty.call(fieldMeta, f));

        const pipeline = [
            { $match: match },
            { $sort: { transactionDate: -1 } },
            {
                $lookup: {
                    from: 'warranties',
                    localField: 'policyNumber',
                    foreignField: 'policyNumber',
                    as: 'warranty'
                }
            },
            {
                $addFields: {
                    packagePaymentMethod: {
                        $cond: {
                            if: {
                                $or: [
                                    { $eq: ['$actionType', 'ชำระค่าซ่อมส่วนต่าง'] },
                                    { $regexMatch: { input: { $ifNull: ['$actionType', ''] }, regex: /ส่วนต่าง/ } }
                                ]
                            },
                            then: 'ชำระค่าซ่อมส่วนต่าง',
                            else: { $arrayElemAt: ['$warranty.payment.method', 0] }
                        }
                    },
                    packagePlan: { $arrayElemAt: ['$warranty.package.plan', 0] },
                    packagePrice: { $arrayElemAt: ['$warranty.package.price', 0] },
                    packageBasePrice: { $arrayElemAt: ['$warranty.package.basePrice', 0] },
                    financeProvider: {
                        $cond: {
                            if: {
                                $or: [
                                    { $eq: ['$actionType', 'ชำระค่าซ่อมส่วนต่าง'] },
                                    { $regexMatch: { input: { $ifNull: ['$actionType', ''] }, regex: /ส่วนต่าง/ } }
                                ]
                            },
                            then: 'Easy.Care',
                            else: {
                                $ifNull: [
                                    '$financeProvider',
                                    { $arrayElemAt: ['$warranty.financeDetails.provider', 0] },
                                    'Easy.Care'
                                ]
                            }
                        }
                    }
                }
            }
        ];

        if (financeProvider && String(financeProvider) !== 'all') {
            pipeline.push({
                $match: {
                    financeProvider: String(financeProvider)
                }
            });
        }
        if (paymentType && String(paymentType) !== 'all') {
            pipeline.push({
                $match: {
                    packagePaymentMethod: { $regex: new RegExp(`^${paymentType}$`, 'i') }
                }
            });
        }
        pipeline.push({ $project: { warranty: 0 } });

        const transactions = await FinanceTransaction.aggregate(pipeline);

        const workbook = new ExcelJS.Workbook();
        workbook.creator = 'EasyCare';
        workbook.created = new Date();

        const ws = workbook.addWorksheet('Transactions');
        ws.columns = finalFields.map(f => ({ key: f, ...fieldMeta[f] }));
        ws.getRow(1).font = { bold: true };

        const moneyFields = new Set(['cashReceived', 'transferAmount', 'changeAmount', 'netTotal', 'financedAmount']);

        for (const tx of (Array.isArray(transactions) ? transactions : [])) {
            const rowData = {};
            for (const f of finalFields) {
                if (f === 'transactionDate') {
                    rowData[f] = tx.transactionDate ? new Date(tx.transactionDate) : null;
                } else if (f === 'financeReceivedDate') {
                    rowData[f] = tx.financeReceivedDate ? new Date(tx.financeReceivedDate) : null;
                } else if (f === 'receivedAsCash') {
                    rowData[f] = tx.financeReceived ? (tx.receivedAsCash ? 'เงินสด (EasyCare)' : 'เงินโอน (Silmin)') : '-';
                } else if (f === 'netTotal' && tx.financeDisplay) {
                    rowData[f] = tx.financeDisplay;
                } else if (moneyFields.has(f)) {
                    rowData[f] = Number(tx[f] || 0);
                } else {
                    rowData[f] = tx[f] ?? '';
                }
            }
            ws.addRow(rowData);
        }

        ws.columns.forEach(col => {
            if (col && (col.key === 'transactionDate' || col.key === 'financeReceivedDate')) {
                col.numFmt = 'dd/mm/yyyy hh:mm';
            }
            if (col && moneyFields.has(col.key)) {
                col.numFmt = '#,##0.00';
            }
        });

        if (String(includeSummary || '1') !== '0') {
            let totalCashReceived = 0;
            let totalChangeAmount = 0;
            let totalTransferAmount = 0;
            let totalRevenue = 0;

            for (const tx of (Array.isArray(transactions) ? transactions : [])) {
                totalCashReceived += Number(tx.cashReceived || 0);
                totalChangeAmount += Number(tx.changeAmount || 0);
                totalTransferAmount += Number(tx.transferAmount || 0);
                totalRevenue += Number(tx.fullRevenue || tx.netTotal || 0);
            }

            const netCash = totalCashReceived - totalChangeAmount;

            const wsSum = workbook.addWorksheet('Summary');
            wsSum.columns = [
                { header: 'รายการ', key: 'label', width: 25 },
                { header: 'ยอดรวม (บาท)', key: 'value', width: 20 }
            ];
            wsSum.getRow(1).font = { bold: true };
            wsSum.addRow({ label: 'ยอดรวมเงินสด', value: netCash });
            wsSum.addRow({ label: 'ยอดรวมเงินโอน', value: totalTransferAmount });
            wsSum.addRow({ label: 'ยอดเงินทอน', value: totalChangeAmount });
            wsSum.addRow({ label: 'รายรับรวมทั้งหมด', value: totalRevenue });
            wsSum.getColumn('value').numFmt = '#,##0.00';
        }

        const safeStart = startDate ? String(startDate) : '';
        const safeEnd = endDate ? String(endDate) : '';
        const fileName = `finance_${safeStart || 'all'}_${safeEnd || 'all'}.xlsx`;

        res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
        res.setHeader('Content-Disposition', `attachment; filename="${fileName}"`);
        await workbook.xlsx.write(res);
        res.end();
    } catch (err) {
        res.status(500).json({ message: err.message });
    }
});

// ═══════════════════════════════════════════════════════════════════
// HEAD OFFICE SETTLEMENT APIS (รับเงินโอนจากสำนักงานใหญ่ SilminMobile)
// ═══════════════════════════════════════════════════════════════════

// ฟังก์ชันคำนวณยอดหักสำหรับรับชำระหนี้: ยอดที่ยังไม่ได้รับจากไฟแนนซ์, ยอดไฟแนนซ์ที่รับเป็นเงินสด, และ เงินทอน
async function getFinanceDeductions(startDate, endDate) {
    const rangeMatchTx = {};
    if (startDate) {
        rangeMatchTx.transactionDate = { ...(rangeMatchTx.transactionDate || {}), $gte: new Date(String(startDate)) };
    }
    if (endDate) {
        rangeMatchTx.transactionDate = { ...(rangeMatchTx.transactionDate || {}), $lte: new Date(String(endDate) + 'T23:59:59.999Z') };
    }
    const incomeMatch = { ...rangeMatchTx, actionType: { $ne: 'คืนเงินชดเชยสละสิทธิ์เครื่อง' }, policyNumber: { $not: /^LN-/ } };

    const aggr = await FinanceTransaction.aggregate([
        { $match: incomeMatch },
        {
            $group: {
                _id: null,
                totalCount: { $sum: 1 },
                totalChange: { $sum: { $ifNull: ["$changeAmount", 0] } },
                changeCount: { $sum: { $cond: [{ $gt: [{ $ifNull: ["$changeAmount", 0] }, 0] }, 1, 0] } },
                unpaidFromFinancedAmount: {
                    $sum: {
                        $cond: [
                            { $eq: ["$financeReceived", true] },
                            0,
                            { $ifNull: ["$financedAmount", 0] }
                        ]
                    }
                },
                unpaidCount: {
                    $sum: {
                        $cond: [
                            { $and: [{ $ne: ["$financeReceived", true] }, { $gt: [{ $ifNull: ["$financedAmount", 0] }, 0] }] },
                            1,
                            0
                        ]
                    }
                },
                cashFinanceFromAmount: {
                    $sum: {
                        $cond: [
                            { $and: [{ $eq: ["$financeReceived", true] }, { $eq: ["$receivedAsCash", true] }] },
                            { $ifNull: ["$financedAmount", 0] },
                            0
                        ]
                    }
                },
                cashFinanceCount: {
                    $sum: {
                        $cond: [
                            { $and: [{ $eq: ["$financeReceived", true] }, { $eq: ["$receivedAsCash", true] }, { $gt: [{ $ifNull: ["$financedAmount", 0] }, 0] }] },
                            1,
                            0
                        ]
                    }
                }
            }
        }
    ]);

    let totalIncomeCount = Number(aggr?.[0]?.totalCount || 0);
    let totalUnpaid = Number(aggr?.[0]?.unpaidFromFinancedAmount || 0);
    let unpaidFinanceCount = Number(aggr?.[0]?.unpaidCount || 0);
    let totalCashFinance = Number(aggr?.[0]?.cashFinanceFromAmount || 0);
    let cashFinanceCount = Number(aggr?.[0]?.cashFinanceCount || 0);
    let totalChange = Number(aggr?.[0]?.totalChange || 0);
    let changeCount = Number(aggr?.[0]?.changeCount || 0);

    // Fallback สำหรับรายการประวัติเดิมที่ไม่มี financedAmount
    const oldFinanceRecords = await FinanceTransaction.find({
        ...incomeMatch,
        financedAmount: { $exists: false },
        financeDisplay: { $exists: true, $ne: null }
    }).lean();

    oldFinanceRecords.forEach(tx => {
        let amount = 0;
        if (tx.financeDisplay && tx.financeDisplay.includes('(')) {
            const match = tx.financeDisplay.match(/\(([^)]+)\)/);
            if (match) amount = parseFloat(match[1]) || 0;
        } else if (tx.financeDisplay) {
            amount = parseFloat(String(tx.financeDisplay).replace(/[^0-9.]/g, '')) || 0;
        }

        if (amount > 0) {
            if (tx.financeReceived !== true) {
                totalUnpaid += amount;
                unpaidFinanceCount += 1;
            } else if (tx.receivedAsCash === true) {
                totalCashFinance += amount;
                cashFinanceCount += 1;
            }
        }
    });

    return {
        totalUnpaid,
        unpaidFinanceCount,
        totalCashFinance,
        cashFinanceCount,
        totalChange,
        changeCount,
        totalIncomeCount
    };
}

// 1. สรุปยอดเงิน: กำไรสะสม, ยอดที่โอนมาแล้ว, และยอดคงค้าง
app.get('/api/finance/hq-settlement/summary', async (req, res) => {
    try {
        const { startDate, endDate } = req.query;

        // คำนวณยอดเงินสะสมจากระบบ P&L
        const profitData = await buildProfitStatementData({ startDate, endDate });
        const totalIncome = Number(profitData?.kpis?.totalIncome || 0);
        const totalExpense = Number(profitData?.kpis?.totalExpense || 0);
        const netProfit = Number(profitData?.kpis?.netProfit || 0);

        // คำนวณยอดที่ยังไม่ได้รับจากไฟแนนซ์, ยอดไฟแนนซ์ที่รับเป็นเงินสด, และ เงินทอน
        const {
            totalUnpaid: unpaidFinance,
            unpaidFinanceCount,
            totalCashFinance: cashFinanceReceived,
            cashFinanceCount,
            totalChange,
            changeCount,
            totalIncomeCount
        } = await getFinanceDeductions(startDate, endDate);

        // ใน รับชำระหนี้: กำไรสุทธิสะสมทั้งหมด ร่วมกับรายจ่าย ไม่หักรายจ่ายออก, ลบยอดรอไฟแนนซ์, ลบยอดไฟแนนซ์ที่รับเป็นเงินสดแล้ว, และลบเงินทอนออก
        const totalNetProfit = Math.max(0, totalIncome - unpaidFinance - cashFinanceReceived - totalChange);

        // รวมยอดที่ สนง.ใหญ่ โอนมาแล้ว
        const matchHq = {};
        if (startDate) {
            matchHq.transferDate = { ...(matchHq.transferDate || {}), $gte: new Date(String(startDate)) };
        }
        if (endDate) {
            matchHq.transferDate = { ...(matchHq.transferDate || {}), $lte: new Date(String(endDate) + 'T23:59:59.999Z') };
        }

        const hqAgg = await HqSettlement.aggregate([
            ...(Object.keys(matchHq).length > 0 ? [{ $match: matchHq }] : []),
            {
                $group: {
                    _id: null,
                    totalReceived: { $sum: '$amount' },
                    hqReceived: {
                        $sum: {
                            $cond: [{ $ne: ['$sourceType', 'loan_repay'] }, '$amount', 0]
                        }
                    },
                    loanRepaidReceived: {
                        $sum: {
                            $cond: [{ $eq: ['$sourceType', 'loan_repay'] }, '$amount', 0]
                        }
                    },
                    receivedCash: {
                        $sum: {
                            $cond: [{ $eq: ['$channel', 'เงินสด'] }, '$amount', 0]
                        }
                    },
                    receivedCashCount: {
                        $sum: {
                            $cond: [{ $eq: ['$channel', 'เงินสด'] }, 1, 0]
                        }
                    },
                    receivedTransfer: {
                        $sum: {
                            $cond: [{ $ne: ['$channel', 'เงินสด'] }, '$amount', 0]
                        }
                    },
                    receivedTransferCount: {
                        $sum: {
                            $cond: [{ $ne: ['$channel', 'เงินสด'] }, 1, 0]
                        }
                    },
                    hqCashReceived: {
                        $sum: {
                            $cond: [{ $and: [{ $ne: ['$sourceType', 'loan_repay'] }, { $eq: ['$channel', 'เงินสด'] }] }, '$amount', 0]
                        }
                    },
                    hqCashCount: {
                        $sum: {
                            $cond: [{ $and: [{ $ne: ['$sourceType', 'loan_repay'] }, { $eq: ['$channel', 'เงินสด'] }] }, 1, 0]
                        }
                    },
                    hqTransferReceived: {
                        $sum: {
                            $cond: [{ $and: [{ $ne: ['$sourceType', 'loan_repay'] }, { $ne: ['$channel', 'เงินสด'] }] }, '$amount', 0]
                        }
                    },
                    hqTransferCount: {
                        $sum: {
                            $cond: [{ $and: [{ $ne: ['$sourceType', 'loan_repay'] }, { $ne: ['$channel', 'เงินสด'] }] }, 1, 0]
                        }
                    },
                    loanRepaidCash: {
                        $sum: {
                            $cond: [{ $and: [{ $eq: ['$sourceType', 'loan_repay'] }, { $eq: ['$channel', 'เงินสด'] }] }, '$amount', 0]
                        }
                    },
                    loanRepaidCashCount: {
                        $sum: {
                            $cond: [{ $and: [{ $eq: ['$sourceType', 'loan_repay'] }, { $eq: ['$channel', 'เงินสด'] }] }, 1, 0]
                        }
                    },
                    loanRepaidTransfer: {
                        $sum: {
                            $cond: [{ $and: [{ $eq: ['$sourceType', 'loan_repay'] }, { $ne: ['$channel', 'เงินสด'] }] }, '$amount', 0]
                        }
                    },
                    loanRepaidTransferCount: {
                        $sum: {
                            $cond: [{ $and: [{ $eq: ['$sourceType', 'loan_repay'] }, { $ne: ['$channel', 'เงินสด'] }] }, 1, 0]
                        }
                    },
                    count: { $sum: 1 }
                }
            }
        ]);

        const totalReceived = Number(hqAgg?.[0]?.totalReceived || 0);
        const hqReceived = Number(hqAgg?.[0]?.hqReceived || 0);
        const loanRepaidReceived = Number(hqAgg?.[0]?.loanRepaidReceived || 0);
        const receivedCash = Number(hqAgg?.[0]?.receivedCash || 0);
        const receivedCashCount = Number(hqAgg?.[0]?.receivedCashCount || 0);
        const receivedTransfer = Number(hqAgg?.[0]?.receivedTransfer || 0);
        const receivedTransferCount = Number(hqAgg?.[0]?.receivedTransferCount || 0);
        const hqCashReceived = Number(hqAgg?.[0]?.hqCashReceived || 0);
        const hqCashCount = Number(hqAgg?.[0]?.hqCashCount || 0);
        const hqTransferReceived = Number(hqAgg?.[0]?.hqTransferReceived || 0);
        const hqTransferCount = Number(hqAgg?.[0]?.hqTransferCount || 0);
        const loanRepaidCash = Number(hqAgg?.[0]?.loanRepaidCash || 0);
        const loanRepaidCashCount = Number(hqAgg?.[0]?.loanRepaidCashCount || 0);
        const loanRepaidTransfer = Number(hqAgg?.[0]?.loanRepaidTransfer || 0);
        const loanRepaidTransferCount = Number(hqAgg?.[0]?.loanRepaidTransferCount || 0);
        const count = Number(hqAgg?.[0]?.count || 0);

        // รวมยอดหนี้คงค้างรอคืนจากเมนูบันทึกให้ยืม (Loan)
        const matchLoan = {};
        if (startDate) {
            matchLoan.loanDate = { ...(matchLoan.loanDate || {}), $gte: new Date(String(startDate)) };
        }
        if (endDate) {
            matchLoan.loanDate = { ...(matchLoan.loanDate || {}), $lte: new Date(String(endDate) + 'T23:59:59.999Z') };
        }

        const loanAgg = await Loan.aggregate([
            ...(Object.keys(matchLoan).length > 0 ? [{ $match: matchLoan }] : []),
            {
                $group: {
                    _id: null,
                    totalRemainingAmount: { $sum: '$remainingAmount' }
                }
            }
        ]);
        const loanRemainingAmount = Number(loanAgg?.[0]?.totalRemainingAmount || 0);
        const rawHqRemainingBalance = Math.max(0, totalNetProfit - hqReceived);
        const remainingBalance = rawHqRemainingBalance + loanRemainingAmount;

        res.json({
            success: true,
            startDate: startDate || null,
            endDate: endDate || null,
            totalNetProfit, // ร่วมกับรายจ่าย ไม่หักรายจ่ายออก, หักยอดรอไฟแนนซ์, ยอดรับเงินสดไฟแนนซ์ และเงินทอนออกแล้ว
            totalIncome,
            totalIncomeCount,
            totalExpense,
            netProfit,
            unpaidFinance,       // ยอดที่ยังไม่ได้รับจากไฟแนนซ์
            unpaidFinanceCount,
            cashFinanceReceived, // ยอดไฟแนนซ์ที่รับเป็นเงินสดแล้ว (เข้าเงินสดยืม EasyCare ไม่เข้า HQ)
            cashFinanceCount,
            totalChange,         // ยอดเงินทอน
            changeCount,
            totalReceived,       // รวมยอดเงินที่ได้รับชำระทั้งหมด (Silmin + คืนเงินยืม)
            hqReceived,          // ยอดที่ได้รับจาก Silmin บริษัทแม่
            loanRepaidReceived,  // ยอดที่ได้รับชำระคืนจากเงินยืม
            receivedCash,        // ยอดที่รับชำระรูปแบบเงินสดทั้งหมด
            receivedCashCount,
            receivedTransfer,    // ยอดที่รับชำระรูปแบบโอนเงิน/เช็ค/อื่นๆ ทั้งหมด
            receivedTransferCount,
            hqCashReceived,
            hqCashCount,
            hqTransferReceived,
            hqTransferCount,
            loanRepaidCash,
            loanRepaidCashCount,
            loanRepaidTransfer,
            loanRepaidTransferCount,
            remainingBalance,    // ยอดหนี้คงค้างรวม (หนี้ Silmin + ยอดหนี้คงค้างรอคืนจากเงินยืม)
            rawHqRemainingBalance, // ยอดหนี้คงค้างเฉพาะ Silmin
            loanRemainingAmount, // ยอดหนี้คงค้างรอคืนจากเงินยืม
            count
        });
    } catch (err) {
        console.error('GET /api/finance/hq-settlement/summary error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// 2. ดึงรายการประวัติการรับเงินโอน/เงินสดจาก สนง.ใหญ่
app.get('/api/finance/hq-settlement', async (req, res) => {
    try {
        const { startDate, endDate, search, channel } = req.query;
        const match = {};
        if (startDate) {
            match.transferDate = { ...(match.transferDate || {}), $gte: new Date(String(startDate)) };
        }
        if (endDate) {
            match.transferDate = { ...(match.transferDate || {}), $lte: new Date(String(endDate) + 'T23:59:59.999Z') };
        }
        if (channel && channel !== 'all') {
            match.channel = String(channel);
        }
        if (search) {
            const regex = new RegExp(String(search).trim(), 'i');
            match.$or = [
                { remark: regex },
                { channel: regex },
                { bankAccount: regex },
                { cashReceiver: regex },
                { refNumber: regex },
                { recordedBy: regex },
                { borrowerName: regex }
            ];
        }

        const settlements = await HqSettlement.find(match).sort({ transferDate: -1, createdAt: -1 }).lean();
        res.json({ success: true, data: settlements });
    } catch (err) {
        console.error('GET /api/finance/hq-settlement error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// 3. บันทึกรายการรับเงินโอน/เงินสดใหม่จาก สนง.ใหญ่
app.post('/api/finance/hq-settlement', async (req, res) => {
    try {
        const { transferDate, amount, channel, bankAccount, cashReceiver, refNumber, remark, evidenceUrls, evidenceUrl, staffName } = req.body;
        if (!amount || Number(amount) <= 0) {
            return res.status(400).json({ success: false, message: 'กรุณาระบุจำนวนเงินที่ถูกต้อง' });
        }

        const urls = Array.isArray(evidenceUrls) ? evidenceUrls : (evidenceUrl ? [evidenceUrl] : []);
        const resolvedChannel = channel || 'โอนเงินเข้าบัญชี';
        const isCash = resolvedChannel === 'เงินสด';
        const cleanCashReceiver = (cashReceiver !== undefined && String(cashReceiver).trim())
            ? String(cashReceiver).trim()
            : (isCash && bankAccount && bankAccount !== '-' ? String(bankAccount).trim() : '');
        const resolvedBankAccount = isCash
            ? (cleanCashReceiver || 'รับเงินสด')
            : (bankAccount && String(bankAccount).trim() ? String(bankAccount).trim() : '-');

        const settlement = await HqSettlement.create({
            transferDate: transferDate ? new Date(transferDate) : new Date(),
            amount: Number(amount),
            channel: resolvedChannel,
            bankAccount: resolvedBankAccount,
            cashReceiver: isCash ? cleanCashReceiver : '',
            refNumber: refNumber || '-',
            remark: remark || '',
            evidenceUrls: urls,
            evidenceUrl: urls.length > 0 ? urls[0] : null,
            recordedBy: staffName || 'System'
        });

        await logAction('HQ Settlement', `บันทึกรับชำระหนี้ (${resolvedChannel}) จากสำนักงานใหญ่ จำนวน ${Number(amount).toLocaleString('th-TH')} บาท`, staffName || 'System');

        res.status(201).json({ success: true, data: settlement });
    } catch (err) {
        console.error('POST /api/finance/hq-settlement error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// ดึงข้อมูลรายการรับเงินโอนเดี่ยวตาม ID
app.get('/api/finance/hq-settlement/:id', async (req, res) => {
    try {
        const item = await HqSettlement.findById(req.params.id).lean();
        if (!item) return res.status(404).json({ success: false, message: 'ไม่พบรายการดังกล่าว' });
        res.json({ success: true, data: item });
    } catch (err) {
        console.error('GET /api/finance/hq-settlement/:id error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// แก้ไขรายการรับเงินโอน/เงินสด
app.put('/api/finance/hq-settlement/:id', async (req, res) => {
    try {
        const { id } = req.params;
        const { transferDate, amount, channel, bankAccount, cashReceiver, refNumber, remark, evidenceUrls, evidenceUrl, staffName } = req.body;
        if (!amount || Number(amount) <= 0) {
            return res.status(400).json({ success: false, message: 'กรุณาระบุจำนวนเงินที่ถูกต้อง' });
        }

        const oldItem = await HqSettlement.findById(id);
        if (!oldItem) return res.status(404).json({ success: false, message: 'ไม่พบรายการดังกล่าว' });

        const urls = Array.isArray(evidenceUrls) ? evidenceUrls : (evidenceUrl ? [evidenceUrl] : []);
        const resolvedChannel = channel || oldItem.channel || 'โอนเงินเข้าบัญชี';
        const isCash = resolvedChannel === 'เงินสด';
        const cleanCashReceiver = isCash
            ? ((cashReceiver !== undefined && String(cashReceiver).trim())
                ? String(cashReceiver).trim()
                : (bankAccount && bankAccount !== '-' ? String(bankAccount).trim() : (oldItem.cashReceiver || '')))
            : '';
        const resolvedBankAccount = isCash
            ? (cleanCashReceiver || 'รับเงินสด')
            : (bankAccount !== undefined ? (String(bankAccount).trim() || '-') : oldItem.bankAccount);

        const updateData = {
            transferDate: transferDate ? new Date(transferDate) : oldItem.transferDate,
            amount: Number(amount),
            channel: resolvedChannel,
            bankAccount: resolvedBankAccount,
            cashReceiver: cleanCashReceiver,
            refNumber: refNumber !== undefined ? refNumber : oldItem.refNumber,
            remark: remark !== undefined ? remark : oldItem.remark,
            evidenceUrls: urls,
            evidenceUrl: urls.length > 0 ? urls[0] : null
        };

        const updated = await HqSettlement.findByIdAndUpdate(id, updateData, { new: true });

        await logAction(
            'Update HQ Settlement',
            `แก้ไขรายการรับชำระหนี้ (${resolvedChannel}): ยอดเงินเดิม ${Number(oldItem.amount).toLocaleString('th-TH')} บาท -> ยอดใหม่ ${Number(amount).toLocaleString('th-TH')} บาท`,
            staffName || 'System'
        );

        res.json({ success: true, data: updated });
    } catch (err) {
        console.error('PUT /api/finance/hq-settlement/:id error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// 4. ลบรายการรับเงินโอน/เงินสด
app.delete('/api/finance/hq-settlement/:id', async (req, res) => {
    try {
        const { id } = req.params;
        const { staffName } = req.body || {};
        const item = await HqSettlement.findByIdAndDelete(id);
        if (!item) return res.status(404).json({ success: false, message: 'ไม่พบรายการดังกล่าว' });

        // หากเป็นรายการคืนเงินยืม ให้ Rollback คืนยอดในสัญญาเงินยืม (ลบเฉพาะงวดที่ตรงกัน)
        if (item.sourceType === 'loan_repay' && item.loanId) {
            const loan = await Loan.findById(item.loanId);
            if (loan) {
                const rolledBackAmount = Number(item.amount || 0);
                loan.repaidAmount = Math.max(0, Number((loan.repaidAmount - rolledBackAmount).toFixed(2)));
                loan.remainingAmount = Math.min(loan.loanAmount, Number((loan.remainingAmount + rolledBackAmount).toFixed(2)));
                if (loan.remainingAmount >= loan.loanAmount) {
                    loan.status = 'active';
                } else if (loan.remainingAmount > 0) {
                    loan.status = 'partial';
                } else {
                    loan.status = 'repaid';
                }
                if (Array.isArray(loan.repayments)) {
                    if (item.repaymentNo !== undefined && item.repaymentNo !== null) {
                        loan.repayments = loan.repayments.filter(r => Number(r.repaymentNo) !== Number(item.repaymentNo));
                    } else {
                        let removedOne = false;
                        loan.repayments = loan.repayments.filter(r => {
                            if (!removedOne && Number(r.amount) === Number(item.amount)) {
                                removedOne = true;
                                return false;
                            }
                            return true;
                        });
                    }
                }
                await loan.save();
            }
        }

        await logAction('Delete HQ Settlement', `ลบรายการรับชำระหนี้/คืนเงินยืม (${item.channel || '-'}) จำนวน ${Number(item.amount).toLocaleString('th-TH')} บาท`, staffName || 'System');

        res.json({ success: true, message: 'ลบรายการสำเร็จ' });
    } catch (err) {
        console.error('DELETE /api/finance/hq-settlement/:id error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// 5. ส่งออกประวัติรับชำระหนี้เป็น Excel
app.get('/api/finance/hq-settlement/export/excel', async (req, res) => {
    try {
        const { startDate, endDate, search, channel } = req.query;
        const match = {};
        if (startDate) {
            match.transferDate = { ...(match.transferDate || {}), $gte: new Date(String(startDate)) };
        }
        if (endDate) {
            match.transferDate = { ...(match.transferDate || {}), $lte: new Date(String(endDate) + 'T23:59:59.999Z') };
        }
        if (channel && channel !== 'all') {
            match.channel = String(channel);
        }
        if (search) {
            const regex = new RegExp(String(search).trim(), 'i');
            match.$or = [
                { remark: regex },
                { channel: regex },
                { bankAccount: regex },
                { cashReceiver: regex },
                { refNumber: regex },
                { recordedBy: regex },
                { borrowerName: regex }
            ];
        }

        const settlements = await HqSettlement.find(match).sort({ transferDate: -1 }).lean();
        const profitData = await buildProfitStatementData({ startDate, endDate });
        const totalIncome = Number(profitData?.kpis?.totalIncome || 0);
        const { totalUnpaid: unpaidFinance, totalCashFinance: cashFinanceReceived, totalChange } = await getFinanceDeductions(startDate, endDate);
        // ใน รับชำระหนี้: กำไรสุทธิสะสมทั้งหมด ร่วมกับรายจ่าย ไม่หักรายจ่ายออก, ลบยอดรอไฟแนนซ์, ลบยอดไฟแนนซ์ที่รับเป็นเงินสดแล้ว, และลบเงินทอนออก
        const totalNetProfit = Math.max(0, totalIncome - unpaidFinance - cashFinanceReceived - totalChange);
        const totalReceived = settlements.reduce((sum, s) => sum + Number(s.amount || 0), 0);
        const hqReceived = settlements.filter(s => s.sourceType !== 'loan_repay').reduce((sum, s) => sum + Number(s.amount || 0), 0);
        const loanRepaidReceived = settlements.filter(s => s.sourceType === 'loan_repay').reduce((sum, s) => sum + Number(s.amount || 0), 0);
        const receivedCash = settlements.filter(s => s.channel === 'เงินสด').reduce((sum, s) => sum + Number(s.amount || 0), 0);
        const receivedTransfer = settlements.filter(s => s.channel !== 'เงินสด').reduce((sum, s) => sum + Number(s.amount || 0), 0);

        // รวมยอดหนี้คงค้างรอคืนจากเมนูบันทึกให้ยืม (Loan)
        const matchLoan = {};
        if (startDate) {
            matchLoan.loanDate = { ...(matchLoan.loanDate || {}), $gte: new Date(String(startDate)) };
        }
        if (endDate) {
            matchLoan.loanDate = { ...(matchLoan.loanDate || {}), $lte: new Date(String(endDate) + 'T23:59:59.999Z') };
        }

        const loanAgg = await Loan.aggregate([
            ...(Object.keys(matchLoan).length > 0 ? [{ $match: matchLoan }] : []),
            {
                $group: {
                    _id: null,
                    totalRemainingAmount: { $sum: '$remainingAmount' }
                }
            }
        ]);
        const loanRemainingAmount = Number(loanAgg?.[0]?.totalRemainingAmount || 0);
        const rawHqRemainingBalance = Math.max(0, totalNetProfit - hqReceived);
        const remainingBalance = rawHqRemainingBalance + loanRemainingAmount;

        const workbook = new ExcelJS.Workbook();
        workbook.creator = 'EasyCare';
        workbook.created = new Date();

        // Sheet 1: รายการรับชำระหนี้จาก สนง.ใหญ่ / รับชำระคืนเงินยืม
        const ws = workbook.addWorksheet('รับชำระหนี้');
        ws.columns = [
            { header: 'ลำดับ', key: 'no', width: 8 },
            { header: 'ประเภทรายการ', key: 'typeLabel', width: 24 },
            { header: 'วันที่โอน/รับชำระ', key: 'transferDate', width: 16 },
            { header: 'ยอดเงิน (บาท)', key: 'amount', width: 20 },
            { header: 'ช่องทาง', key: 'channel', width: 20 },
            { header: 'บัญชีธนาคาร / ผู้รับเงินสด', key: 'bankAccount', width: 28 },
            { header: 'เลขที่อ้างอิง/สัญญา', key: 'refNumber', width: 18 },
            { header: 'หมายเหตุ', key: 'remark', width: 40 },
            { header: 'ผู้บันทึก', key: 'recordedBy', width: 18 },
            { header: 'ลิงก์สลิปหลักฐาน', key: 'evidenceUrl', width: 35 }
        ];
        ws.getRow(1).font = { bold: true, color: { argb: 'FFFFFFFF' } };
        ws.getRow(1).fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FF0D9488' } };

        settlements.forEach((s, idx) => {
            const isLoanRepay = s.sourceType === 'loan_repay';
            const isCash = s.channel === 'เงินสด';
            const typeLabel = isLoanRepay
                ? (isCash ? 'รับชำระคืนเงินยืม (เงินสด)' : 'รับชำระคืนเงินยืม')
                : (isCash ? 'รับเงินสดจาก สนง.ใหญ่' : 'รับเงินโอนจาก สนง.ใหญ่');
            const accountDisplay = isCash
                ? (s.cashReceiver || (s.bankAccount && s.bankAccount !== '-' ? s.bankAccount : 'รับเงินสด'))
                : (s.bankAccount || '-');
            ws.addRow({
                no: idx + 1,
                typeLabel,
                transferDate: s.transferDate ? new Date(s.transferDate) : null,
                amount: Number(s.amount || 0),
                channel: s.channel || '-',
                bankAccount: accountDisplay,
                refNumber: s.refNumber || '-',
                remark: s.remark || '-',
                recordedBy: s.recordedBy || '-',
                evidenceUrl: (s.evidenceUrls && s.evidenceUrls.length > 0) ? s.evidenceUrls.join(', ') : (s.evidenceUrl || '-')
            });
        });

        ws.getColumn('amount').numFmt = '#,##0.00';
        ws.getColumn('transferDate').numFmt = 'dd/mm/yyyy';

        // Sheet 2: สรุปภาพรวม
        const wsSummary = workbook.addWorksheet('สรุปยอดการจัดสรร');
        wsSummary.columns = [
            { header: 'รายการสรุป', key: 'label', width: 50 },
            { header: 'จำนวนเงิน (บาท)', key: 'value', width: 22 }
        ];
        wsSummary.getRow(1).font = { bold: true, color: { argb: 'FFFFFFFF' } };
        wsSummary.getRow(1).fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FF0D9488' } };

        wsSummary.addRow({ label: 'ยอดรายรับสะสมทั้งหมด (รวมรายจ่าย)', value: totalIncome });
        wsSummary.addRow({ label: 'หัก: ยอดเงินที่รอรับจากไฟแนนซ์ (ยังไม่ได้รับ)', value: unpaidFinance });
        if (cashFinanceReceived > 0) {
            wsSummary.addRow({ label: 'หัก: ยอดเงินที่รับเข้า Easy.Care (เข้าเงินสดยืม)', value: cashFinanceReceived });
        }
        wsSummary.addRow({ label: 'หัก: ยอดเงินทอนลูกค้า', value: totalChange });
        wsSummary.addRow({ label: 'กำไรสุทธิสะสมทั้งหมด (ฐานรับชำระหนี้สุทธิ)', value: totalNetProfit });
        wsSummary.addRow({ label: 'ยอดเงินที่ Silmin (บริษัทแม่) ชำระมาแล้ว', value: hqReceived });
        if (loanRepaidReceived > 0) {
            wsSummary.addRow({ label: 'ยอดเงินที่ได้รับชำระคืนจากเงินยืม (Easy.Care)', value: loanRepaidReceived });
        }
        wsSummary.addRow({ label: '  - แยกเป็นรูปแบบเงินสด (Cash)', value: receivedCash });
        wsSummary.addRow({ label: '  - แยกเป็นรูปแบบโอนเงิน / เช็ค / อื่นๆ', value: receivedTransfer });
        wsSummary.addRow({ label: 'รวมยอดเงินที่ได้รับชำระแล้วทั้งหมด', value: totalReceived });
        wsSummary.addRow({ label: 'ยอดหนี้คงค้างที่รอรับจาก Silmin (บริษัทแม่)', value: rawHqRemainingBalance });
        if (loanRemainingAmount > 0) {
            wsSummary.addRow({ label: 'บวก: ยอดหนี้คงค้างรอคืนจากเงินยืม (Easy.Care)', value: loanRemainingAmount });
        }
        wsSummary.addRow({ label: 'ยอดหนี้คงค้างสุทธิรวม', value: remainingBalance });
        wsSummary.addRow({ label: 'จำนวนรายการที่รับชำระทั้งหมด (รายการ)', value: settlements.length });
        wsSummary.getColumn('value').numFmt = '#,##0.00';

        const safeStart = startDate ? String(startDate) : '';
        const safeEnd = endDate ? String(endDate) : '';
        const fileName = `hq_settlement_${safeStart || 'all'}_${safeEnd || 'all'}.xlsx`;

        res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
        res.setHeader('Content-Disposition', `attachment; filename="${fileName}"`);
        await workbook.xlsx.write(res);
        res.end();
    } catch (err) {
        console.error('Export hq settlement excel error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// ═══════════════════════════════════════════════════════════════════
// LOANS & CASH ADVANCES API (ระบบบันทึกให้ยืมจากยอดรายรับ)
// ═══════════════════════════════════════════════════════════════════

async function generateLoanNumber() {
    const now = new Date();
    const y = now.getFullYear();
    const m = String(now.getMonth() + 1).padStart(2, '0');
    const prefix = `LN-${y}${m}-`;
    const latest = await Loan.findOne({ loanNumber: new RegExp(`^${prefix}`) }).sort({ loanNumber: -1 }).lean();
    let nextNum = 1;
    if (latest && latest.loanNumber) {
        const suffix = parseInt(String(latest.loanNumber).replace(prefix, ''), 10);
        if (Number.isFinite(suffix) && suffix >= 1) nextNum = suffix + 1;
    }
    return `${prefix}${String(nextNum).padStart(4, '0')}`;
}

// 1. สรุปภาพรวมยอดเงินยืม
app.get('/api/finance/loans/summary', async (req, res) => {
    try {
        const { startDate, endDate } = req.query;
        const match = {};
        if (startDate) {
            match.loanDate = { ...(match.loanDate || {}), $gte: new Date(String(startDate)) };
        }
        if (endDate) {
            match.loanDate = { ...(match.loanDate || {}), $lte: new Date(String(endDate) + 'T23:59:59.999Z') };
        }

        const agg = await Loan.aggregate([
            ...(Object.keys(match).length > 0 ? [{ $match: match }] : []),
            {
                $group: {
                    _id: null,
                    totalLoanAmount: { $sum: '$loanAmount' },
                    loanDisbursedCash: {
                        $sum: {
                            $cond: [{ $eq: [{ $ifNull: ['$channel', { $ifNull: ['$fundSource', 'เงินสด'] }] }, 'เงินสด'] }, '$loanAmount', 0]
                        }
                    },
                    loanDisbursedTransfer: {
                        $sum: {
                            $cond: [{ $ne: [{ $ifNull: ['$channel', { $ifNull: ['$fundSource', 'เงินสด'] }] }, 'เงินสด'] }, '$loanAmount', 0]
                        }
                    },
                    totalRepaidAmount: { $sum: '$repaidAmount' },
                    totalRemainingAmount: { $sum: '$remainingAmount' },
                    totalCount: { $sum: 1 },
                    activeCount: {
                        $sum: { $cond: [{ $in: ['$status', ['active', 'partial', 'overdue']] }, 1, 0] }
                    },
                    repaidCount: {
                        $sum: { $cond: [{ $eq: ['$status', 'repaid'] }, 1, 0] }
                    }
                }
            }
        ]);

        const summary = agg[0] || {
            totalLoanAmount: 0,
            loanDisbursedCash: 0,
            loanDisbursedTransfer: 0,
            totalRepaidAmount: 0,
            totalRemainingAmount: 0,
            totalCount: 0,
            activeCount: 0,
            repaidCount: 0
        };

        // นับรายการที่เกินกำหนด (overdue)
        const now = new Date();
        const overdueCount = await Loan.countDocuments({
            ...match,
            status: { $in: ['active', 'partial', 'overdue'] },
            dueDate: { $lt: now }
        });

        // คำนวณสัดส่วนยอดรับคืนเงินยืมแยกตามช่องทาง (เงินสด vs โอนเงิน/อื่นๆ)
        const repayChannelAgg = await Loan.aggregate([
            ...(Object.keys(match).length > 0 ? [{ $match: match }] : []),
            { $unwind: { path: '$repayments', preserveNullAndEmptyArrays: false } },
            {
                $addFields: {
                    __repayIsCash: {
                        $or: [
                            { $eq: ['$repayments.channel', 'เงินสด'] },
                            {
                                $and: [
                                    { $eq: [{ $ifNull: ['$repayments.channel', ''] }, ''] },
                                    { $regexMatch: { input: { $ifNull: ['$repayments.fundDestination', ''] }, regex: 'เงินสด', options: 'i' } }
                                ]
                            }
                        ]
                    }
                }
            },
            {
                $group: {
                    _id: null,
                    repaidCashAmount: { $sum: { $cond: ['$__repayIsCash', { $ifNull: ['$repayments.amount', 0] }, 0] } },
                    repaidCashCount: { $sum: { $cond: ['$__repayIsCash', 1, 0] } },
                    repaidTransferAmount: { $sum: { $cond: ['$__repayIsCash', 0, { $ifNull: ['$repayments.amount', 0] }] } },
                    repaidTransferCount: { $sum: { $cond: ['$__repayIsCash', 0, 1] } }
                }
            }
        ]);
        const repaidCashAmount = Number(repayChannelAgg?.[0]?.repaidCashAmount || 0);
        const repaidCashCount = Number(repayChannelAgg?.[0]?.repaidCashCount || 0);
        const repaidTransferAmount = Number(repayChannelAgg?.[0]?.repaidTransferAmount || 0);
        const repaidTransferCount = Number(repayChannelAgg?.[0]?.repaidTransferCount || 0);

        // คำนวณยอดเงินที่ได้รับแล้วจาก สนง.ใหญ่ Silmin (ไม่รวมรายการคืนเงินยืม loan_repay เพื่อไม่ให้นับซ้ำ)
        const matchHq = { sourceType: { $ne: 'loan_repay' } };
        if (startDate) {
            matchHq.transferDate = { ...(matchHq.transferDate || {}), $gte: new Date(String(startDate)) };
        }
        if (endDate) {
            matchHq.transferDate = { ...(matchHq.transferDate || {}), $lte: new Date(String(endDate) + 'T23:59:59.999Z') };
        }

        const hqAgg = await HqSettlement.aggregate([
            { $match: matchHq },
            {
                $group: {
                    _id: null,
                    totalReceived: { $sum: '$amount' },
                    hqCashReceived: { $sum: { $cond: [{ $eq: ['$channel', 'เงินสด'] }, '$amount', 0] } },
                    hqCashCount: { $sum: { $cond: [{ $eq: ['$channel', 'เงินสด'] }, 1, 0] } },
                    hqTransferReceived: { $sum: { $cond: [{ $ne: ['$channel', 'เงินสด'] }, '$amount', 0] } },
                    hqTransferCount: { $sum: { $cond: [{ $ne: ['$channel', 'เงินสด'] }, 1, 0] } },
                    count: { $sum: 1 }
                }
            }
        ]);
        const totalHqReceived = Number(hqAgg?.[0]?.totalReceived || 0);
        const hqCashReceived = Number(hqAgg?.[0]?.hqCashReceived || 0);
        const hqCashCount = Number(hqAgg?.[0]?.hqCashCount || 0);
        const hqTransferReceived = Number(hqAgg?.[0]?.hqTransferReceived || 0);
        const hqTransferCount = Number(hqAgg?.[0]?.hqTransferCount || 0);
        const totalHqCount = Number(hqAgg?.[0]?.count || 0);

        // รวมยอดเงินสดที่รับจากไฟแนนซ์ (financeReceived = true และ receivedAsCash = true ตามช่วงวันที่)
        const matchCashFinance = {
            actionType: { $ne: 'คืนเงินชดเชยสละสิทธิ์เครื่อง' },
            policyNumber: { $not: /^LN-/ },
            financeReceived: true,
            receivedAsCash: true
        };
        if (startDate) {
            matchCashFinance.transactionDate = { ...(matchCashFinance.transactionDate || {}), $gte: new Date(String(startDate)) };
        }
        if (endDate) {
            matchCashFinance.transactionDate = { ...(matchCashFinance.transactionDate || {}), $lte: new Date(String(endDate) + 'T23:59:59.999Z') };
        }

        const cashFinanceAgg = await FinanceTransaction.aggregate([
            { $match: matchCashFinance },
            {
                $group: {
                    _id: null,
                    totalCashFinance: { $sum: { $ifNull: ["$financedAmount", 0] } },
                    count: { $sum: { $cond: [{ $gt: [{ $ifNull: ["$financedAmount", 0] }, 0] }, 1, 0] } }
                }
            }
        ]);
        let totalCashFinance = Number(cashFinanceAgg?.[0]?.totalCashFinance || 0);
        let totalCashFinanceCount = Number(cashFinanceAgg?.[0]?.count || 0);

        // Fallback สำหรับรายการประวัติเดิมที่ไม่มี financedAmount
        const oldCashFinanceRecords = await FinanceTransaction.find({
            ...matchCashFinance,
            financedAmount: { $exists: false },
            financeDisplay: { $exists: true, $ne: null }
        }).lean();

        oldCashFinanceRecords.forEach(tx => {
            let amount = 0;
            if (tx.financeDisplay && tx.financeDisplay.includes('(')) {
                const match = tx.financeDisplay.match(/\(([^)]+)\)/);
                if (match) amount = parseFloat(match[1]) || 0;
            } else if (tx.financeDisplay) {
                amount = parseFloat(String(tx.financeDisplay).replace(/[^0-9.]/g, '')) || 0;
            }
            if (amount > 0) {
                totalCashFinance += amount;
                totalCashFinanceCount += 1;
            }
        });

        // คำนวณรายจ่ายเคลมรวมและแจกแจงที่มา (เคลม + เงินชดเชย + บันทึกเอง) ตามช่วงวันที่กรอง
        const claimExpenseBreakdown = await calculateTotalClaimExpense({ startDate, endDate });
        const totalClaimExpense = claimExpenseBreakdown.totalClaimExpense;

        // ยอดเงินสดทั้งหมดของ EasyCare = (เงินโอนจาก สนง.ใหญ่ + เงินสดที่รับจากไฟแนนซ์) - รายจ่ายเคลมรวม - รายจ่ายบริหารรวม
        const totalCashInflow = totalHqReceived + totalCashFinance;
        // คำนวณรายจ่ายบริหารรวม (AdminExpense) ตามช่วงวันที่กรอง
        const matchAdmin = {};
        if (startDate) {
            matchAdmin.expenseDate = { ...(matchAdmin.expenseDate || {}), $gte: new Date(String(startDate)) };
        }
        if (endDate) {
            matchAdmin.expenseDate = { ...(matchAdmin.expenseDate || {}), $lte: new Date(String(endDate) + 'T23:59:59.999Z') };
        }

        const adminAgg = await AdminExpense.aggregate([
            ...(Object.keys(matchAdmin).length > 0 ? [{ $match: matchAdmin }] : []),
            {
                $group: {
                    _id: null,
                    totalAdminExpense: { $sum: '$amount' },
                    count: { $sum: 1 }
                }
            }
        ]);
        const totalAdminExpense = Number(adminAgg?.[0]?.totalAdminExpense || 0);
        const totalAdminExpenseCount = Number(adminAgg?.[0]?.count || 0);

        const adminCategoryBreakdown = await AdminExpense.aggregate([
            ...(Object.keys(matchAdmin).length > 0 ? [{ $match: matchAdmin }] : []),
            {
                $group: {
                    _id: { $ifNull: ['$category', 'ทั่วไป'] },
                    amount: { $sum: '$amount' },
                    count: { $sum: 1 }
                }
            },
            { $sort: { amount: -1 } }
        ]);

        const totalReceived = Number((totalCashInflow - totalClaimExpense - totalAdminExpense).toFixed(2));
        // ยอดเงินคงเหลือพร้อมให้ยืม = ยอดที่ได้รับแล้ว ลบด้วย ยอดหนี้คงค้างรอคืน (ติดลบได้หากให้ยืมเกินยอดเงินสดที่มี)
        const availableFunds = Number((totalReceived - (summary.totalRemainingAmount || 0)).toFixed(2));

        // แยกยอดคงเหลือหลังหักเงินยืมออกเป็นฝั่ง "เงินสด" และฝั่ง "เงินโอน"
        // - totalCashFinance (receivedAsCash = true คือ "รับเข้า Easy.Care โดยตรง" จากบริษัทไฟแนนซ์) เป็นยอดเงินโอนเข้าบัญชี Easy.Care
        // - หักรายจ่ายเคลม + รายจ่ายบริหาร ออกจากฝั่งเงินโอน (บัญชีบริษัท)
        const loanDisbursedCash = Number(summary.loanDisbursedCash || 0);
        const loanDisbursedTransfer = Number(summary.loanDisbursedTransfer || 0);
        const totalCashPoolReceived = Number(hqCashReceived.toFixed(2));
        const totalTransferPoolReceived = Number((hqTransferReceived + totalCashFinance - totalClaimExpense - totalAdminExpense).toFixed(2));
        const availableCashFunds = Number((totalCashPoolReceived - loanDisbursedCash + repaidCashAmount).toFixed(2));
        const availableTransferFunds = Number((totalTransferPoolReceived - loanDisbursedTransfer + repaidTransferAmount).toFixed(2));

        res.json({
            success: true,
            summary: {
                ...summary,
                startDate: startDate || null,
                endDate: endDate || null,
                overdueCount,
                repaidCashAmount,
                repaidCashCount,
                repaidTransferAmount,
                repaidTransferCount,
                totalHqReceived,
                hqCashReceived,
                hqCashCount,
                hqTransferReceived,
                hqTransferCount,
                totalHqCount,
                totalCashFinance,
                totalCashFinanceCount,
                totalCashInflow,
                claimExpenseBreakdown,
                totalClaimExpense,
                totalAdminExpense,
                totalAdminExpenseCount,
                adminCategoryBreakdown,
                totalCashPoolReceived,
                totalTransferPoolReceived,
                totalReceived,
                availableCashFunds,
                availableTransferFunds,
                availableFunds,
                availableCash: totalReceived
            }
        });
    } catch (err) {
        console.error('GET /api/finance/loans/summary error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// Helper: สร้างเงื่อนไขกรองช่องทางเงินสด / โอนเงิน สำหรับรายการเงินยืม
function buildLoanChannelMatch(channel) {
    if (!channel || channel === 'all') return null;
    if (channel === 'เงินสด') {
        return {
            $or: [
                { channel: 'เงินสด' },
                { 'repayments.channel': 'เงินสด' },
                { repayments: { $elemMatch: { channel: { $exists: false }, fundDestination: /เงินสด/i } } },
                { channel: { $exists: false }, fundSource: 'เงินสด', 'repayments.0': { $exists: false } }
            ]
        };
    }
    if (channel === 'โอนเงินเข้าบัญชี') {
        return {
            $or: [
                { channel: 'โอนเงินเข้าบัญชี' },
                { 'repayments.channel': 'โอนเงินเข้าบัญชี' },
                { repayments: { $elemMatch: { channel: { $exists: false }, fundDestination: { $not: /เงินสด/i } } } }
            ]
        };
    }
    return {
        $or: [
            { channel: String(channel) },
            { 'repayments.channel': String(channel) }
        ]
    };
}

// 2. ดึงรายการเงินยืมทั้งหมด (รองรับตัวกรอง)
app.get('/api/finance/loans', async (req, res) => {
    try {
        const { search, status, startDate, endDate, channel } = req.query;
        const andConditions = [];

        if (startDate || endDate) {
            const loanDateCond = {};
            if (startDate) loanDateCond.$gte = new Date(String(startDate));
            if (endDate) loanDateCond.$lte = new Date(String(endDate) + 'T23:59:59.999Z');
            andConditions.push({ loanDate: loanDateCond });
        }
        if (status && status !== 'all') {
            if (status === 'active') {
                andConditions.push({ status: { $in: ['active', 'partial'] } });
            } else if (status === 'overdue') {
                andConditions.push({
                    status: { $in: ['active', 'partial', 'overdue'] },
                    dueDate: { $lt: new Date() }
                });
            } else {
                andConditions.push({ status: String(status) });
            }
        }

        const chMatch = buildLoanChannelMatch(channel);
        if (chMatch) andConditions.push(chMatch);

        if (search) {
            const regex = new RegExp(String(search).trim(), 'i');
            andConditions.push({
                $or: [
                    { loanNumber: regex },
                    { borrowerName: regex },
                    { borrowerPhone: regex },
                    { reason: regex },
                    { recordedBy: regex },
                    { bankAccount: regex },
                    { cashReceiver: regex }
                ]
            });
        }

        const match = andConditions.length > 0 ? { $and: andConditions } : {};
        const loans = await Loan.find(match).sort({ loanDate: -1, createdAt: -1 }).lean();

        // คำนวณสถานะ overdue ให้แบบ dynamic
        const now = new Date();
        const updatedLoans = loans.map(l => {
            const isOverdue = l.status !== 'repaid' && l.dueDate && new Date(l.dueDate) < now;
            return {
                ...l,
                isOverdue
            };
        });

        res.json({ success: true, data: updatedLoans });
    } catch (err) {
        console.error('GET /api/finance/loans error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// 2.5 ดึงรายชื่อผู้ขอยืมเงินทั้งหมดที่เคยมีในระบบ (สำหรับทำ Autocomplete / Datalist)
app.get('/api/finance/loans/borrowers', async (req, res) => {
    try {
        const borrowers = await Loan.aggregate([
            { $match: { borrowerName: { $exists: true, $ne: '' } } },
            {
                $group: {
                    _id: '$borrowerName',
                    borrowerName: { $first: '$borrowerName' },
                    borrowerPhone: { $first: '$borrowerPhone' }
                }
            },
            { $sort: { borrowerName: 1 } }
        ]);

        const data = borrowers.map(b => ({
            name: b.borrowerName,
            phone: (b.borrowerPhone && b.borrowerPhone !== '-') ? b.borrowerPhone : ''
        }));

        res.json({ success: true, data });
    } catch (err) {
        console.error('GET /api/finance/loans/borrowers error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// 3. ดึงรายละเอียดเงินยืมเดี่ยวตาม ID
app.get('/api/finance/loans/:id', async (req, res) => {
    try {
        const loan = await Loan.findById(req.params.id).lean();
        if (!loan) return res.status(404).json({ success: false, message: 'ไม่พบข้อมูลรายการเงินยืม' });
        res.json({ success: true, data: loan });
    } catch (err) {
        console.error('GET /api/finance/loans/:id error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// 4. บันทึกการให้ยืมเงินใหม่
app.post('/api/finance/loans', async (req, res) => {
    try {
        const {
            borrowerName, borrowerPhone, loanDate, dueDate,
            loanAmount, reason, evidenceUrls, evidenceUrl,
            channel, bankAccount, cashReceiver,
            staffName, notes
        } = req.body;

        const amount = Number(loanAmount);
        if (!amount || amount <= 0) {
            return res.status(400).json({ success: false, message: 'กรุณาระบุจำนวนเงินที่ถูกต้อง' });
        }
        if (!borrowerName || !borrowerName.trim()) {
            return res.status(400).json({ success: false, message: 'กรุณาระบุชื่อผู้ยืม' });
        }

        const loanNumber = await generateLoanNumber();
        const urls = Array.isArray(evidenceUrls) ? evidenceUrls : (evidenceUrl ? [evidenceUrl] : []);
        const resolvedChannel = channel || 'เงินสด';
        const isCash = resolvedChannel === 'เงินสด';
        const cleanCashReceiver = isCash ? String(cashReceiver || '').trim() : '';
        const cleanBankAccount = isCash ? '' : String(bankAccount || '').trim();

        const newLoan = await Loan.create({
            loanNumber,
            borrowerName: borrowerName.trim(),
            borrowerType: '-',
            borrowerPhone: borrowerPhone || '-',
            loanDate: loanDate ? new Date(loanDate) : new Date(),
            dueDate: dueDate ? new Date(dueDate) : null,
            loanAmount: amount,
            repaidAmount: 0,
            remainingAmount: amount,
            channel: resolvedChannel,
            bankAccount: cleanBankAccount,
            cashReceiver: cleanCashReceiver,
            fundSource: resolvedChannel,
            branch: '-',
            reason: reason ? reason.trim() : 'ยืมเงินทดรองจ่าย',
            evidenceUrls: urls,
            evidenceUrl: urls[0] || null,
            approvedBy: '-',
            recordedBy: staffName || 'System',
            status: 'active',
            repayments: [],
            notes: notes || ''
        });

        await logAction('Create Loan', `บันทึกให้ยืมเงิน (${resolvedChannel}) สัญญา: ${newLoan.loanNumber} ให้แก่ ${newLoan.borrowerName} จำนวน ${amount.toLocaleString('th-TH')} บาท`, staffName || 'System');

        res.status(201).json({ success: true, data: newLoan });
    } catch (err) {
        console.error('POST /api/finance/loans error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// 5. บันทึกรับชำระคืนเงินยืม (Repayment)
app.post('/api/finance/loans/:id/repay', async (req, res) => {
    try {
        const { id } = req.params;
        const { amount, repaymentDate, fundDestination, evidenceUrls, evidenceUrl, remark, staffName, channel, bankAccount, cashReceiver } = req.body;

        const repayAmt = Number(amount);
        if (!repayAmt || repayAmt <= 0) {
            return res.status(400).json({ success: false, message: 'กรุณาระบุจำนวนเงินคืนที่ถูกต้อง' });
        }

        const loan = await Loan.findById(id);
        if (!loan) return res.status(404).json({ success: false, message: 'ไม่พบรายการเงินยืม' });

        if (loan.status === 'repaid' || loan.remainingAmount <= 0) {
            return res.status(400).json({ success: false, message: 'สัญญานี้ได้ชำระคืนครบถ้วนแล้ว' });
        }

        if (repayAmt > loan.remainingAmount) {
            return res.status(400).json({
                success: false,
                message: `จำนวนเงินคืน (${repayAmt.toLocaleString()} บาท) เกินยอดหนี้คงเหลือ (${loan.remainingAmount.toLocaleString()} บาท)`
            });
        }

        const urls = Array.isArray(evidenceUrls) ? evidenceUrls : (evidenceUrl ? [evidenceUrl] : []);
        const repaymentNo = (loan.repayments ? loan.repayments.length : 0) + 1;

        loan.repaidAmount = Number((loan.repaidAmount + repayAmt).toFixed(2));
        loan.remainingAmount = Number((loan.remainingAmount - repayAmt).toFixed(2));

        if (loan.remainingAmount <= 0) {
            loan.remainingAmount = 0;
            loan.status = 'repaid';
        } else {
            loan.status = 'partial';
        }

        const repDate = repaymentDate ? new Date(repaymentDate) : new Date();
        const displayRemark = (remark && remark.trim())
            ? remark.trim()
            : `รับชำระคืนเงินยืม สัญญา: ${loan.loanNumber} (${loan.borrowerName}) งวดที่ ${repaymentNo}`;

        const assignedChannel = channel || 'โอนเงินเข้าบัญชี';
        const isCash = assignedChannel === 'เงินสด';
        const cleanCashReceiver = isCash
            ? (String(cashReceiver || '').trim() || (bankAccount && bankAccount !== '-' && bankAccount !== 'บัญชีบริษัท EasyCare' ? String(bankAccount).trim() : (staffName || 'รับเงินสด')))
            : '';
        const assignedBankAccount = isCash
            ? (cleanCashReceiver || 'รับเงินสด')
            : (bankAccount || (fundDestination && fundDestination !== '-' ? fundDestination : 'บัญชีบริษัท EasyCare'));

        loan.repayments.push({
            repaymentNo,
            repaymentDate: repDate,
            amount: repayAmt,
            channel: assignedChannel,
            cashReceiver: cleanCashReceiver,
            fundDestination: assignedBankAccount,
            evidenceUrls: urls,
            evidenceUrl: urls[0] || null,
            remark: displayRemark,
            recordedBy: staffName || 'System'
        });

        await loan.save();

        // สร้างรายการในตารางรับชำระหนี้ (HqSettlement) โดยอัตโนมัติ
        const hqRecord = await HqSettlement.create({
            transferDate: repDate,
            amount: repayAmt,
            channel: assignedChannel,
            bankAccount: assignedBankAccount,
            cashReceiver: cleanCashReceiver,
            refNumber: `${loan.loanNumber}#${repaymentNo}`,
            remark: displayRemark,
            evidenceUrls: urls,
            evidenceUrl: urls[0] || null,
            recordedBy: staffName || 'System',
            sourceType: 'loan_repay',
            loanId: loan._id,
            borrowerName: loan.borrowerName,
            repaymentNo: repaymentNo
        });

        await logAction('Repay Loan', `บันทึกรับคืนเงินยืม (${assignedChannel}) สัญญา: ${loan.loanNumber} งวดที่ ${repaymentNo} จำนวน ${repayAmt.toLocaleString('th-TH')} บาท (ลงบันทึกรับชำระหนี้ ID: ${hqRecord._id})`, staffName || 'System');

        res.json({ success: true, data: loan, hqSettlement: hqRecord });
    } catch (err) {
        console.error('POST /api/finance/loans/:id/repay error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// 6. แก้ไขข้อมูลสัญญาเงินยืม
app.put('/api/finance/loans/:id', async (req, res) => {
    try {
        const { id } = req.params;
        const {
            borrowerName,
            borrowerPhone,
            loanAmount,
            loanDate,
            dueDate,
            reason,
            channel,
            bankAccount,
            cashReceiver,
            evidenceUrls,
            evidenceUrl,
            notes,
            staffName
        } = req.body;

        const loan = await Loan.findById(id);
        if (!loan) return res.status(404).json({ success: false, message: 'ไม่พบรายการเงินยืม' });

        if (borrowerName !== undefined) {
            if (!borrowerName.trim()) {
                return res.status(400).json({ success: false, message: 'กรุณาระบุชื่อผู้ยืม' });
            }
            loan.borrowerName = borrowerName.trim();
        }

        if (borrowerPhone !== undefined) {
            loan.borrowerPhone = borrowerPhone.trim() || '-';
        }

        if (loanAmount !== undefined) {
            const amount = Number(loanAmount);
            if (isNaN(amount) || amount <= 0) {
                return res.status(400).json({ success: false, message: 'กรุณาระบุจำนวนเงินที่ถูกต้อง (มากกว่า 0 บาท)' });
            }
            const currentRepaid = Number(loan.repaidAmount || 0);
            if (amount < currentRepaid) {
                return res.status(400).json({
                    success: false,
                    message: `ยอดเงินให้ยืมใหม่ (${amount.toLocaleString('th-TH')} ฿) ต้องไม่น้อยกว่ายอดที่รับชำระคืนแล้ว (${currentRepaid.toLocaleString('th-TH')} ฿)`
                });
            }
            loan.loanAmount = amount;
            loan.remainingAmount = Number((amount - currentRepaid).toFixed(2));
            if (loan.remainingAmount <= 0) {
                loan.remainingAmount = 0;
                loan.status = 'repaid';
            } else if (currentRepaid > 0) {
                loan.status = 'partial';
            } else {
                loan.status = 'active';
            }
        }

        if (loanDate !== undefined) {
            loan.loanDate = loanDate ? new Date(loanDate) : new Date();
        }

        if (dueDate !== undefined) {
            loan.dueDate = dueDate ? new Date(dueDate) : null;
        }

        if (reason !== undefined) {
            if (!reason.trim()) {
                return res.status(400).json({ success: false, message: 'กรุณาระบุเหตุผลหรือวัตถุประสงค์ในการยืม' });
            }
            loan.reason = reason.trim();
        }

        if (channel !== undefined) {
            const resolvedCh = channel || 'เงินสด';
            loan.channel = resolvedCh;
            loan.fundSource = resolvedCh;
            if (resolvedCh === 'เงินสด') {
                loan.cashReceiver = String(cashReceiver || '').trim();
                loan.bankAccount = '';
            } else {
                loan.bankAccount = String(bankAccount || '').trim();
                loan.cashReceiver = '';
            }
        } else {
            if (bankAccount !== undefined) loan.bankAccount = String(bankAccount || '').trim();
            if (cashReceiver !== undefined) loan.cashReceiver = String(cashReceiver || '').trim();
        }

        if (evidenceUrls !== undefined || evidenceUrl !== undefined) {
            const urls = Array.isArray(evidenceUrls) ? evidenceUrls : (evidenceUrl ? [evidenceUrl] : []);
            loan.evidenceUrls = urls;
            loan.evidenceUrl = urls[0] || null;
        }

        if (notes !== undefined) {
            loan.notes = notes;
        }

        await loan.save();
        await logAction('Update Loan', `แก้ไขข้อมูลสัญญาเงินยืม: ${loan.loanNumber} (ผู้ยืม: ${loan.borrowerName}, ยอดเงิน: ${loan.loanAmount.toLocaleString('th-TH')} ฿)`, staffName || 'System');

        res.json({ success: true, data: loan });
    } catch (err) {
        console.error('PUT /api/finance/loans/:id error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// 7. ลบสัญญาเงินยืม
app.delete('/api/finance/loans/:id', async (req, res) => {
    try {
        const { id } = req.params;
        const { staffName } = req.body || {};

        const loan = await Loan.findById(id);
        if (!loan) return res.status(404).json({ success: false, message: 'ไม่พบรายการเงินยืม' });

        // ลบ FinanceTransaction ที่เกี่ยวข้อง
        await FinanceTransaction.deleteMany({ policyNumber: loan.loanNumber });
        // ลบรายการใน HqSettlement ที่เกิดจากการคืนเงินยืมของสัญญานี้
        await HqSettlement.deleteMany({ loanId: id });
        await Loan.findByIdAndDelete(id);

        await logAction('Delete Loan', `ลบสัญญาเงินยืมเลขที่: ${loan.loanNumber} ของ ${loan.borrowerName}`, staffName || 'System');

        res.json({ success: true, message: 'ลบรายการเงินยืมเรียบร้อยแล้ว' });
    } catch (err) {
        console.error('DELETE /api/finance/loans/:id error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// 8. Export Excel รายการเงินยืม
app.get('/api/finance/loans/export/excel', async (req, res) => {
    try {
        const { search, status, startDate, endDate, channel } = req.query;
        const andConditions = [];

        if (startDate || endDate) {
            const loanDateCond = {};
            if (startDate) loanDateCond.$gte = new Date(String(startDate));
            if (endDate) loanDateCond.$lte = new Date(String(endDate) + 'T23:59:59.999Z');
            andConditions.push({ loanDate: loanDateCond });
        }
        if (status && status !== 'all') {
            if (status === 'active') andConditions.push({ status: { $in: ['active', 'partial'] } });
            else if (status === 'overdue') {
                andConditions.push({
                    status: { $in: ['active', 'partial', 'overdue'] },
                    dueDate: { $lt: new Date() }
                });
            }
            else andConditions.push({ status: String(status) });
        }

        const chMatch = buildLoanChannelMatch(channel);
        if (chMatch) andConditions.push(chMatch);

        if (search) {
            const regex = new RegExp(String(search).trim(), 'i');
            andConditions.push({
                $or: [
                    { loanNumber: regex },
                    { borrowerName: regex },
                    { borrowerPhone: regex },
                    { reason: regex },
                    { bankAccount: regex },
                    { cashReceiver: regex }
                ]
            });
        }

        const match = andConditions.length > 0 ? { $and: andConditions } : {};
        const loans = await Loan.find(match).sort({ loanDate: -1 }).lean();

        const workbook = new ExcelJS.Workbook();
        workbook.creator = 'EasyCare';
        workbook.created = new Date();

        const ws = workbook.addWorksheet('รายการเงินยืม');
        ws.columns = [
            { header: 'ลำดับ', key: 'no', width: 8 },
            { header: 'วันที่ยืม', key: 'loanDate', width: 15 },
            { header: 'เลขที่สัญญา', key: 'loanNumber', width: 18 },
            { header: 'ผู้ขอยืม', key: 'borrowerName', width: 22 },
            { header: 'เบอร์ติดต่อ', key: 'borrowerPhone', width: 15 },
            { header: 'ช่องทางจ่ายเงิน', key: 'channel', width: 18 },
            { header: 'ยอดเงินที่ยืม (บาท)', key: 'loanAmount', width: 20 },
            { header: 'ยอดคืนแล้ว (บาท)', key: 'repaidAmount', width: 20 },
            { header: 'ยอดคงค้าง (บาท)', key: 'remainingAmount', width: 20 },
            { header: 'กำหนดคืน', key: 'dueDate', width: 15 },
            { header: 'สถานะ', key: 'status', width: 16 },
            { header: 'วัตถุประสงค์', key: 'reason', width: 30 },
            { header: 'ผู้บันทึก', key: 'recordedBy', width: 18 }
        ];

        ws.getRow(1).font = { bold: true, color: { argb: 'FFFFFFFF' } };
        ws.getRow(1).fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FF0D9488' } };

        const statusMap = {
            'active': 'กำลังยืม',
            'partial': 'คืนบางส่วน',
            'repaid': 'คืนครบแล้ว',
            'overdue': 'เกินกำหนด'
        };

        loans.forEach((l, idx) => {
            const isOver = l.status !== 'repaid' && l.dueDate && new Date(l.dueDate) < new Date();
            const stText = isOver ? 'เกินกำหนด' : (statusMap[l.status] || l.status);

            ws.addRow({
                no: idx + 1,
                loanDate: l.loanDate ? new Date(l.loanDate).toLocaleDateString('th-TH') : '-',
                loanNumber: l.loanNumber || '-',
                borrowerName: l.borrowerName || '-',
                borrowerPhone: l.borrowerPhone || '-',
                channel: l.channel || l.fundSource || 'เงินสด',
                loanAmount: Number(l.loanAmount || 0),
                repaidAmount: Number(l.repaidAmount || 0),
                remainingAmount: Number(l.remainingAmount || 0),
                dueDate: l.dueDate ? new Date(l.dueDate).toLocaleDateString('th-TH') : '-',
                status: stText,
                reason: l.reason || '-',
                recordedBy: l.recordedBy || '-'
            });
        });

        // Summary row
        const totalLoan = loans.reduce((s, l) => s + Number(l.loanAmount || 0), 0);
        const totalRepaid = loans.reduce((s, l) => s + Number(l.repaidAmount || 0), 0);
        const totalRem = loans.reduce((s, l) => s + Number(l.remainingAmount || 0), 0);

        const summaryRow = ws.addRow({
            no: '',
            loanDate: '',
            loanNumber: '',
            borrowerName: 'รวมทั้งหมด',
            borrowerPhone: '',
            channel: '',
            loanAmount: totalLoan,
            repaidAmount: totalRepaid,
            remainingAmount: totalRem,
            dueDate: '',
            status: '',
            reason: '',
            recordedBy: ''
        });
        summaryRow.font = { bold: true };

        const safeStart = startDate ? String(startDate) : '';
        const safeEnd = endDate ? String(endDate) : '';
        const fileName = `loans_${safeStart || 'all'}_${safeEnd || 'all'}.xlsx`;

        res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
        res.setHeader('Content-Disposition', `attachment; filename="${fileName}"`);
        await workbook.xlsx.write(res);
        res.end();
    } catch (err) {
        console.error('Export loans excel error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// Create new claim (with image upload)
app.post('/api/claims', claimUpload.array('images', 10), async (req, res) => {
    try {
        const {
            warrantyId, policyNumber, memberId, customerName, customerPhone,
            deviceModel, imei, serialNumber, color, symptoms, staffName,
            claimShopName,
            returnMethod, pickupBranch, deliveryAddressType, deliveryAddressDetail,
            devicePowerState
        } = req.body;

        // Generate unique Claim ID: SML + 6 digits
        let claimId;
        let isUnique = false;
        while (!isUnique) {
            const randomNum = Math.floor(100000 + Math.random() * 900000);
            claimId = `SML${randomNum}`;
            const existing = await Claim.findOne({ claimId });
            if (!existing) isUnique = true;
        }

        // Collect uploaded file paths (Cloudinary URLs)
        const images = req.files ? req.files.map(f => f.path) : [];

        const claimData = {
            claimId,
            warrantyId,
            policyNumber,
            memberId,
            claimShopName: String(claimShopName || '').trim(),
            customerName,
            customerPhone,
            deviceModel,
            devicePowerState: devicePowerState === 'off' ? 'off' : 'on',
            imei,
            serialNumber,
            color,
            claimDate: new Date(),
            symptoms,
            images,
            staffName,
            returnMethod,
            pickupBranch: returnMethod === 'pickup' ? pickupBranch : '',
            deliveryAddressType: returnMethod === 'delivery' ? deliveryAddressType : undefined,
            deliveryAddressDetail: returnMethod === 'delivery' ? deliveryAddressDetail : ''
        };

        // Parse deviceCondition if provided
        if (req.body.deviceCondition) {
            try {
                claimData.deviceCondition = JSON.parse(req.body.deviceCondition);
            } catch (e) {
                console.error('Error parsing deviceCondition:', e);
            }
        }

        const newClaim = new Claim(claimData);

        await newClaim.save();

        // Update Warranty status to 'Wait for Claim'
        await Warranty.findByIdAndUpdate(warrantyId, { claimStatus: 'pending' });

        await recordAuditLog(req, {
            module: 'CLAIMS',
            actionType: 'CREATE',
            action: 'เปิดงานเคลมใหม่',
            detail: `เปิดงานเคลมใหม่รหัส ${newClaim.claimId} (ลูกค้า: ${customerName || '-'}, อาการเสีย: ${newClaim.damageType || '-'}, สาขา: ${newClaim.claimShopName || '-'})`,
            targetId: newClaim.claimId,
            targetType: 'Claim',
            metadata: { claimId: newClaim.claimId, customerName, damageType: newClaim.damageType, shopName: newClaim.claimShopName }
        });
        res.status(201).json({ success: true, claim: newClaim });
    } catch (err) {
        res.status(400).json({ success: false, message: err.message });
    }
});

function isCustomerDecisionUpdateTitle(title) {
    const t = String(title || '').trim();
    return t === 'ลูกค้าตกลงรับเครื่องคืนและชำระเงินส่วนต่าง' ||
        t.startsWith('ลูกค้าตกลงรับเครื่องคืนและชำระเงินส่วนต่าง') ||
        t === 'ลูกค้าสละสิทธิ์เครื่องและรับเงินชดเชย' ||
        t.startsWith('ลูกค้าสละสิทธิ์เครื่องและรับเงินชดเชย');
}

function computeClaimRepairTotalFromUpdates(claim) {
    if (!claim) return 0;
    const updates = Array.isArray(claim.updates) ? claim.updates : [];
    if (updates.length > 0) {
        return updates.reduce((sum, u) => {
            if (!u || isCustomerDecisionUpdateTitle(u.title)) return sum;
            const c = Number(u.cost || 0);
            return sum + (Number.isFinite(c) && c > 0 ? c : 0);
        }, 0);
    }
    return Math.max(0, Number(claim.totalCost || 0));
}

// Get all claims
app.get('/api/claims', async (req, res) => {
    try {
        const claims = await Claim.aggregate([
            { $sort: { createdAt: -1 } },
            {
                $lookup: {
                    from: 'warranties',
                    localField: 'warrantyId',
                    foreignField: '_id',
                    as: 'warrantyInfo'
                }
            },
            {
                $addFields: {
                    'policyNumber': { $ifNull: ['$policyNumber', { $arrayElemAt: ['$warrantyInfo.policyNumber', 0] }] },
                    'imei': { $ifNull: ['$imei', { $arrayElemAt: ['$warrantyInfo.device.imei', 0] }] },
                    'serialNumber': { $ifNull: ['$serialNumber', { $arrayElemAt: ['$warrantyInfo.device.serial', 0] }] },
                    'color': { $ifNull: ['$color', { $arrayElemAt: ['$warrantyInfo.device.color', 0] }] }
                }
            },
            { $project: { warrantyInfo: 0 } }
        ]);
        res.json(claims);
    } catch (err) {
        res.status(500).json({ message: err.message });
    }
});

// Get claim by Warranty ID (for printing receipt)
app.get('/api/claims/warranty/:warrantyId', async (req, res) => {
    try {
        const claim = await Claim.findOne({ warrantyId: req.params.warrantyId }).sort({ createdAt: -1 });
        if (!claim) return res.status(404).json({ success: false, message: 'Claim not found' });
        res.json({ success: true, claim });
    } catch (err) {
        res.status(500).json({ success: false, message: err.message });
    }
});

// Get pending claims (status = 'รอเคลม')
app.get('/api/claims/pending', async (req, res) => {
    try {
        // Base filter (status + date range); search is applied after lookup so package branch (shopName) is searchable
        const { search, ...dateQuery } = req.query || {};
        const baseMatchQuery = buildClaimFilterMatch(dateQuery, { status: { $in: ['รอเคลม', 'รอการตัดสินใจจากลูกค้า'] } });

        const pipeline = [
            { $match: baseMatchQuery },
            { $sort: { createdAt: -1 } },
            {
                $lookup: {
                    from: 'warranties',
                    localField: 'warrantyId',
                    foreignField: '_id',
                    as: 'warrantyInfo'
                }
            },
            {
                $addFields: {
                    'policyNumber': { $ifNull: ['$policyNumber', { $arrayElemAt: ['$warrantyInfo.policyNumber', 0] }] },
                    'imei': { $ifNull: ['$imei', { $arrayElemAt: ['$warrantyInfo.device.imei', 0] }] },
                    'serialNumber': { $ifNull: ['$serialNumber', { $arrayElemAt: ['$warrantyInfo.device.serial', 0] }] },
                    'color': { $ifNull: ['$color', { $arrayElemAt: ['$warrantyInfo.device.color', 0] }] },
                    'shopName': { $arrayElemAt: ['$warrantyInfo.shopName', 0] }
                }
            },
            { $project: { warrantyInfo: 0 } }
        ];

        if (search && String(search).trim()) {
            const regex = { $regex: String(search).trim(), $options: 'i' };
            pipeline.push({
                $match: {
                    $or: [
                        { customerName: regex },
                        { customerPhone: regex },
                        { claimId: regex },
                        { policyNumber: regex },
                        { imei: regex },
                        { deviceModel: regex },
                        { shopName: regex },
                        { claimShopName: regex },
                        { staffName: regex }
                    ]
                }
            });
        }

        const claims = await Claim.aggregate(pipeline);

        const now = Date.now();
        const MS_PER_DAY = 24 * 60 * 60 * 1000;

        const enriched = (claims || []).map(c => {
            const updates = Array.isArray(c.updates) ? c.updates : [];
            const lastUpdate = updates.length > 0 ? updates[updates.length - 1] : null;
            const lastUpdateDateRaw = (lastUpdate && lastUpdate.date) ? lastUpdate.date : (c.claimDate || c.createdAt);
            const lastUpdateTime = lastUpdateDateRaw ? new Date(lastUpdateDateRaw).getTime() : NaN;

            const daysSinceUpdate = Number.isFinite(lastUpdateTime)
                ? Math.floor((now - lastUpdateTime) / MS_PER_DAY)
                : 0;

            const isOverdue = daysSinceUpdate >= 5;

            return {
                ...c,
                isOverdue,
                daysOverdue: isOverdue ? daysSinceUpdate : 0,
            };
        });

        res.json(enriched);
    } catch (err) {
        res.status(500).json({ message: err.message });
    }
});

// Get claim history by Warranty ID
app.get('/api/claims/history/:warrantyId', async (req, res) => {
    try {
        const claims = await Claim.aggregate([
            { $match: { warrantyId: new mongoose.Types.ObjectId(req.params.warrantyId) } },
            { $sort: { createdAt: -1 } },
            {
                $lookup: {
                    from: 'warranties',
                    localField: 'warrantyId',
                    foreignField: '_id',
                    as: 'warrantyInfo'
                }
            },
            {
                $addFields: {
                    'policyNumber': { $ifNull: ['$policyNumber', { $arrayElemAt: ['$warrantyInfo.policyNumber', 0] }] },
                    'imei': { $ifNull: ['$imei', { $arrayElemAt: ['$warrantyInfo.device.imei', 0] }] },
                    'serialNumber': { $ifNull: ['$serialNumber', { $arrayElemAt: ['$warrantyInfo.device.serial', 0] }] },
                    'color': { $ifNull: ['$color', { $arrayElemAt: ['$warrantyInfo.device.color', 0] }] }
                }
            },
            { $project: { warrantyInfo: 0 } }
        ]);
        res.json(claims);
    } catch (err) {
        res.status(500).json({ message: err.message });
    }
});

// Add status update to a claim
app.post('/api/claims/:id/updates', claimUpload.fields([
    { name: 'images', maxCount: 10 },
    { name: 'evidenceImages', maxCount: 10 }
]), async (req, res) => {
    try {
        const claim = await Claim.findById(req.params.id);
        if (!claim) return res.status(404).json({ success: false, message: 'ไม่พบข้อมูลการเคลม' });
        if (claim.status === 'รอการตัดสินใจจากลูกค้า') {
            return res.status(400).json({ success: false, message: 'ไม่สามารถอัปเดตขั้นตอนการซ่อมได้เนื่องจากยังอยู่ในสถานะ รอการตัดสินใจจากลูกค้า กรุณาบันทึกการตัดสินใจของลูกค้าก่อน' });
        }

        const images = (req.files && req.files.images) ? req.files.images.map(f => f.path) : [];
        const evidenceImages = (req.files && req.files.evidenceImages) ? req.files.evidenceImages.map(f => f.path) : [];
        let costItems = [];
        if (req.body.costItems) {
            try {
                const parsed = JSON.parse(req.body.costItems);
                if (Array.isArray(parsed)) {
                    costItems = parsed
                        .map(item => ({
                            label: String(item?.label || '').trim(),
                            amount: Math.max(0, parseFloat(item?.amount) || 0),
                            evidenceUrl: String(item?.evidenceUrl || '').trim()
                        }))
                        .filter(item => item.amount > 0 || item.label !== '' || item.evidenceUrl !== '');
                }
            } catch (e) {
                console.error('Error parsing costItems:', e);
            }
        }
        const cost = costItems.length > 0
            ? costItems.reduce((sum, item) => sum + item.amount, 0)
            : (parseFloat(req.body.cost) || 0);
        const centerName = String(req.body.centerName || '').trim();
        const centerLocation = String(req.body.centerLocation || '').trim();
        const centerPhone = String(req.body.centerPhone || '').trim();
        const technicianName = String(req.body.technicianName || '').trim();
        const technicianPhone = String(req.body.technicianPhone || '').trim();
        const nextStep = (claim.updates ? claim.updates.length : 0) + 2; // +2 because step 1 = "รับเครื่อง" (auto)

        let recordedBy = String(req.body.recordedBy || req.body.staffName || '').trim();
        if (!recordedBy) {
            try {
                if (req.headers['x-staff-name']) {
                    recordedBy = decodeURIComponent(req.headers['x-staff-name']);
                }
            } catch (_) {
                recordedBy = req.headers['x-staff-name'] || '';
            }
        }
        if (!recordedBy) {
            recordedBy = claim.staffName || 'System';
        }



        let shouldApplyCost = true;
        let currentCoverageLeft = null;
        if (cost > 0 && claim.warrantyId) {
            const warranty = await Warranty.findById(claim.warrantyId);
            if (warranty) {
                const remaining = Number(warranty.remainingLimit ?? 0);
                currentCoverageLeft = Number.isFinite(remaining) ? remaining : 0;
                if (cost > currentCoverageLeft) {
                    const refundAmount = currentCoverageLeft;
                    const excessCost = cost - currentCoverageLeft;
                    claim.excessCost = excessCost;
                    claim.refundAmount = refundAmount;
                    claim.customerDecision = 'รอตัดสินใจ';
                    claim.status = 'รอการตัดสินใจจากลูกค้า';
                    shouldApplyCost = false;

                    // Append (เกินวงเงิน) to the title
                    if (req.body.title && !req.body.title.includes('(เกินวงเงิน)')) {
                        req.body.title = `${req.body.title} (เกินวงเงิน)`;
                    }
                }
            }
        }

        let stepDate = new Date();
        if (req.body.updateDate) {
            const parts = String(req.body.updateDate).trim().split('-').map(Number);
            if (parts.length === 3 && parts[0] && parts[1] && parts[2]) {
                const d = new Date(parts[0], parts[1] - 1, parts[2], stepDate.getHours(), stepDate.getMinutes(), stepDate.getSeconds(), stepDate.getMilliseconds());
                if (!isNaN(d.getTime())) {
                    stepDate = d;
                }
            }
        }

        claim.updates.push({
            step: nextStep,
            title: req.body.title || '',
            date: stepDate,
            cost: cost,
            costItems: costItems,
            centerName,
            centerLocation,
            centerPhone,
            technicianName,
            technicianPhone,
            images: images,
            evidenceImages: [...new Set([...evidenceImages, ...costItems.map(i => i.evidenceUrl).filter(Boolean)])],
            recordedBy: recordedBy
        });

        if (shouldApplyCost) {
            claim.totalCost = (claim.totalCost || 0) + cost;
        }
        await claim.save();

        // Sync usedCoverage on Warranty based on total claim cost
        try {
            if (claim.warrantyId) {
                const agg = await Claim.aggregate([
                    { $match: { warrantyId: claim.warrantyId } },
                    { $group: { _id: '$warrantyId', totalUsed: { $sum: { $ifNull: ['$totalCost', 0] } } } }
                ]);
                const totalUsed = agg && agg[0] ? Number(agg[0].totalUsed || 0) : 0;
                await Warranty.findByIdAndUpdate(claim.warrantyId, { usedCoverage: totalUsed });
                await expireWarrantyIfNoRemaining(claim.warrantyId);
            }
        } catch (e) {
            console.error('Failed to sync usedCoverage from claims:', e);
        }

        if (io) io.emit('claimUpdate', { claimId: claim.claimId, id: claim._id.toString(), warrantyId: claim.warrantyId?.toString() });

        await recordAuditLog(req, {
            module: 'TRACKING',
            actionType: 'STATUS_CHANGE',
            action: 'อัปเดตสถานะงานเคลม',
            detail: `อัปเดตงานเคลม ${claim.claimId}: "${req.body.title || 'อัปเดตขั้นตอน'}" (ค่าใช้จ่าย: ${cost} บาท, ศูนย์ซ่อม: ${centerName || '-'})`,
            targetId: claim.claimId,
            targetType: 'Claim',
            metadata: { claimId: claim.claimId, step: nextStep, title: req.body.title, cost, centerName, technicianName }
        });

        res.json({ success: true, claim });
    } catch (err) {
        res.status(400).json({ success: false, message: err.message });
    }
});

// Edit status update in a claim
app.put('/api/claims/:id/updates/:updateId', claimUpload.fields([
    { name: 'images', maxCount: 10 },
    { name: 'evidenceImages', maxCount: 10 }
]), async (req, res) => {
    try {
        const claim = await Claim.findById(req.params.id);
        if (!claim) return res.status(404).json({ success: false, message: 'ไม่พบข้อมูลการเคลม' });

        // Find the update subdocument
        let update = claim.updates ? claim.updates.id(req.params.updateId) : null;
        if (!update && Array.isArray(claim.updates)) {
            update = claim.updates.find(u => String(u._id) === req.params.updateId || String(u.step) === req.params.updateId);
        }
        if (!update) {
            return res.status(404).json({ success: false, message: 'ไม่พบข้อมูลขั้นตอนที่ต้องการแก้ไข' });
        }

        const oldCost = Number(update.cost || 0);
        let costItems = null;
        if (req.body.costItems !== undefined) {
            try {
                const parsed = JSON.parse(req.body.costItems);
                if (Array.isArray(parsed)) {
                    costItems = parsed
                        .map(item => ({
                            label: String(item?.label || '').trim(),
                            amount: Math.max(0, parseFloat(item?.amount) || 0),
                            evidenceUrl: String(item?.evidenceUrl || '').trim()
                        }))
                        .filter(item => item.amount > 0 || item.label !== '' || item.evidenceUrl !== '');
                }
            } catch (e) {
                console.error('Error parsing edit costItems:', e);
            }
        }
        const newCost = Array.isArray(costItems)
            ? costItems.reduce((sum, item) => sum + item.amount, 0)
            : Math.max(0, parseFloat(req.body.cost) || 0);

        // Kept images from frontend
        let keptImages = [];
        let keptEvidenceImages = [];
        try {
            if (req.body.keptImages) keptImages = JSON.parse(req.body.keptImages);
            if (req.body.keptEvidenceImages) keptEvidenceImages = JSON.parse(req.body.keptEvidenceImages);
        } catch (e) {
            console.error('Error parsing kept images:', e);
        }

        const newImages = (req.files && req.files.images) ? req.files.images.map(f => f.path) : [];
        const newEvidenceImages = (req.files && req.files.evidenceImages) ? req.files.evidenceImages.map(f => f.path) : [];

        const combinedImages = [...keptImages, ...newImages];
        const combinedEvidenceImages = [...keptEvidenceImages, ...newEvidenceImages];



        // Check warranty coverage if cost increased
        const costDiff = newCost - oldCost;
        const isOverLimitStep = String(update.title || '').includes('(เกินวงเงิน)') && claim.status === 'รอการตัดสินใจจากลูกค้า';
        if (costDiff > 0 && claim.warrantyId && !isCustomerDecisionUpdateTitle(update.title)) {
            const warranty = await Warranty.findById(claim.warrantyId);
            if (warranty) {
                const remaining = Math.max(0, Number(warranty.remainingLimit ?? (warranty.coverageLimit - warranty.usedCoverage)));
                if (isOverLimitStep) {
                    claim.excessCost = Math.max(0, Number(claim.excessCost || 0) + costDiff);
                } else if (Number.isFinite(remaining) && costDiff > remaining) {
                    return res.status(400).json({
                        success: false,
                        message: `ค่าใช้จ่ายที่เพิ่มขึ้น (${costDiff.toLocaleString()} บาท) เกินวงเงินประกันคงเหลือ (${remaining.toLocaleString()} บาท)`
                    });
                }
            }
        } else if (costDiff < 0 && isOverLimitStep) {
            claim.excessCost = Math.max(0, Number(claim.excessCost || 0) + costDiff);
        }

        // Update fields
        update.title = String(req.body.title || update.title).trim();
        update.cost = newCost;
        if (Array.isArray(costItems)) {
            update.costItems = costItems;
        }
        if (req.body.updateDate) {
            const parts = String(req.body.updateDate).trim().split('-').map(Number);
            if (parts.length === 3 && parts[0] && parts[1] && parts[2]) {
                const baseTime = (update.date && !isNaN(new Date(update.date).getTime())) ? new Date(update.date) : new Date();
                const d = new Date(parts[0], parts[1] - 1, parts[2], baseTime.getHours(), baseTime.getMinutes(), baseTime.getSeconds(), baseTime.getMilliseconds());
                if (!isNaN(d.getTime())) {
                    update.date = d;
                }
            }
        }
        update.centerName = String(req.body.centerName !== undefined ? req.body.centerName : update.centerName).trim();
        update.centerLocation = String(req.body.centerLocation !== undefined ? req.body.centerLocation : update.centerLocation).trim();
        update.centerPhone = String(req.body.centerPhone !== undefined ? req.body.centerPhone : update.centerPhone).trim();
        update.technicianName = String(req.body.technicianName !== undefined ? req.body.technicianName : update.technicianName).trim();
        update.technicianPhone = String(req.body.technicianPhone !== undefined ? req.body.technicianPhone : update.technicianPhone).trim();
        update.images = combinedImages;
        const itemEvUrls = Array.isArray(costItems) ? costItems.map(i => i.evidenceUrl).filter(Boolean) : [];
        update.evidenceImages = [...new Set([...combinedEvidenceImages, ...itemEvUrls])];

        let editRecordedBy = String(req.body.recordedBy || req.body.staffName || '').trim();
        if (!editRecordedBy) {
            try {
                if (req.headers['x-staff-name']) {
                    editRecordedBy = decodeURIComponent(req.headers['x-staff-name']);
                }
            } catch (_) {
                editRecordedBy = req.headers['x-staff-name'] || '';
            }
        }
        if (editRecordedBy) {
            update.recordedBy = editRecordedBy;
        } else if (!update.recordedBy) {
            update.recordedBy = claim.staffName || 'System';
        }

        // Recalculate claim.totalCost (excluding customer decision steps so excess payment is not double-counted)
        claim.totalCost = computeClaimRepairTotalFromUpdates(claim);
        await claim.save();

        // Sync warranty usedCoverage (capped at warranty.currentLimit)
        if (claim.warrantyId) {
            try {
                const agg = await Claim.aggregate([
                    { $match: { warrantyId: claim.warrantyId } },
                    { $group: { _id: '$warrantyId', totalUsed: { $sum: { $ifNull: ['$totalCost', 0] } } } }
                ]);
                const rawTotalUsed = agg && agg[0] ? Number(agg[0].totalUsed || 0) : 0;
                const wDoc = await Warranty.findById(claim.warrantyId);
                const maxCov = wDoc ? Number(wDoc.currentLimit ?? Infinity) : Infinity;
                const totalUsed = Number.isFinite(maxCov) ? Math.min(rawTotalUsed, maxCov) : rawTotalUsed;
                await Warranty.findByIdAndUpdate(claim.warrantyId, { usedCoverage: totalUsed });
                await expireWarrantyIfNoRemaining(claim.warrantyId);
            } catch (e) {
                console.error('Failed to sync usedCoverage from claim edit:', e);
            }
        }

        if (io) io.emit('claimUpdate', { claimId: claim.claimId, id: claim._id.toString(), warrantyId: claim.warrantyId?.toString() });

        await recordAuditLog(req, {
            module: 'TRACKING',
            actionType: 'STATUS_CHANGE',
            action: 'แก้ไขขั้นตอนงานเคลม',
            detail: `แก้ไขงานเคลม ${claim.claimId} ขั้นตอนที่ ${update.step}: "${update.title}" (ค่าใช้จ่าย: ${newCost} บาท)`,
            targetId: claim.claimId,
            targetType: 'Claim',
            metadata: { claimId: claim.claimId, step: update.step, title: update.title, oldCost, newCost }
        });

        res.json({ success: true, claim, update });
    } catch (err) {
        console.error('Edit claim update error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// Customer decision when repair cost exceeds remaining coverage
app.post('/api/claims/:id/decision', async (req, res) => {
    try {
        const claim = await Claim.findById(req.params.id);
        if (!claim) return res.status(404).json({ success: false, message: 'ไม่พบข้อมูลการเคลม' });

        const warranty = claim.warrantyId ? await Warranty.findById(claim.warrantyId) : null;
        if (!warranty) return res.status(400).json({ success: false, message: 'ไม่พบข้อมูลสัญญาประกัน' });

        const decision = String(req.body.decision || '').trim();
        const staffName = String(req.body.staffName || claim.staffName || warranty.staffName || 'System').trim();

        const excessCost = Number(claim.excessCost || 0);
        const refundAmount = Number(claim.refundAmount || 0);

        if (claim.status !== 'รอการตัดสินใจจากลูกค้า') {
            return res.status(400).json({ success: false, message: 'สถานะเคลมไม่อยู่ในขั้นตอนรอการตัดสินใจ' });
        }
        if (!Number.isFinite(excessCost) || excessCost < 0 || !Number.isFinite(refundAmount) || refundAmount < 0) {
            return res.status(400).json({ success: false, message: 'ข้อมูลวงเงินส่วนต่างไม่ถูกต้อง' });
        }

        if (decision === 'pay_excess') {
            const paymentMethod = String(req.body.paymentMethod || '').trim();
            const cashReceived = Math.max(0, Number(req.body.cashReceived || 0));
            const transferAmount = Math.max(0, Number(req.body.transferAmount || 0));
            const changeAmount = Math.max(0, Number(req.body.changeAmount || 0));
            const evidenceUrl = String(req.body.evidenceUrl || '').trim();

            let pMethod = paymentMethod;
            if (!pMethod) {
                if (cashReceived > 0) pMethod = 'เงินสด';
                else if (transferAmount > 0) pMethod = 'โอนเงิน';
            }

            // คำนวณ netTotal = (รับเงินสด - เงินทอน) + โอนเงิน
            const netTotal = (cashReceived - changeAmount) + transferAmount;

            const transaction = await FinanceTransaction.create({
                policyNumber: claim.policyNumber,
                customerName: claim.customerName || warranty.customer?.firstName || '-',
                actionType: 'ชำระค่าซ่อมส่วนต่าง',
                financeProvider: 'Easy.Care',
                paymentMethod: pMethod,
                cashReceived: cashReceived,
                transferAmount: transferAmount,
                changeAmount: changeAmount,
                netTotal: netTotal,
                fullRevenue: netTotal,
                branch: warranty.shopName || null,
                evidenceUrl: evidenceUrl,
                recordedBy: staffName
            });

            claim.customerDecision = 'จ่ายส่วนต่าง';
            claim.status = 'รอเคลม';
            claim.totalCost = (claim.totalCost || 0) + refundAmount;

            // นำ evidenceUrl ไปผูกกับอัปเดตเคลมด้วยเพื่อให้มีรูปแสดงใน Timeline
            claim.updates.push({
                step: (claim.updates ? claim.updates.length : 0) + 2,
                title: 'ลูกค้าตกลงรับเครื่องคืนและชำระเงินส่วนต่าง',
                date: new Date(),
                cost: excessCost,
                images: [],
                evidenceImages: evidenceUrl ? [evidenceUrl] : [],
                recordedBy: staffName
            });

            await claim.save();

            const warrantyNewUsed = Number(warranty.usedCoverage || 0) + refundAmount;
            await Warranty.findByIdAndUpdate(warranty._id, { usedCoverage: warrantyNewUsed });
            await expireWarrantyIfNoRemaining(warranty._id);

            await recordAuditLog(req, {
                module: 'TRACKING',
                actionType: 'SETTLEMENT',
                action: 'ลูกค้าตกลงชำระค่าซ่อมส่วนต่าง',
                detail: `งานเคลม ${claim.claimId} ลูกค้าชำระค่าซ่อมส่วนต่าง ${excessCost.toLocaleString()} บาท (${pMethod})`,
                targetId: claim.claimId,
                targetType: 'Claim',
                metadata: { claimId: claim.claimId, decision: 'pay_excess', excessCost, paymentMethod: pMethod }
            });

            if (io) io.emit('claimUpdate', { claimId: claim.claimId, id: claim._id.toString(), warrantyId: claim.warrantyId?.toString() });
            return res.json({ success: true, claim, transaction });
        }

        if (decision === 'refund') {
            const paymentMethod = String(req.body.paymentMethod || 'คืนเงิน').trim();
            const evidenceUrl = String(req.body.evidenceUrl || '').trim();

            const transaction = await FinanceTransaction.create({
                policyNumber: claim.policyNumber,
                customerName: claim.customerName || warranty.customer?.firstName || '-',
                actionType: 'คืนเงินชดเชยสละสิทธิ์เครื่อง',
                paymentMethod: paymentMethod,
                cashReceived: 0,
                transferAmount: 0,
                changeAmount: 0,
                netTotal: -Math.abs(refundAmount),
                branch: warranty.shopName || null,
                evidenceUrl: evidenceUrl,
                recordedBy: staffName
            });

            claim.customerDecision = 'รับเงินชดเชย';
            claim.status = 'ลูกค้าสละสิทธิ์เครื่อง';
            claim.updates.push({
                step: (claim.updates ? claim.updates.length : 0) + 2,
                title: 'ลูกค้าสละสิทธิ์เครื่องและรับเงินชดเชย',
                date: new Date(),
                cost: 0,
                images: [],
                evidenceImages: evidenceUrl ? [evidenceUrl] : [],
                recordedBy: staffName
            });
            await claim.save();

            const warrantyNewUsed = Number(warranty.usedCoverage || 0) + refundAmount;
            await Warranty.findByIdAndUpdate(warranty._id, {
                usedCoverage: warrantyNewUsed,
                claimStatus: 'completed'
            });
            await expireWarrantyIfNoRemaining(warranty._id);

            await recordAuditLog(req, {
                module: 'TRACKING',
                actionType: 'SETTLEMENT',
                action: 'ลูกค้าสละสิทธิ์เครื่องและรับเงินชดเชย',
                detail: `งานเคลม ${claim.claimId} ลูกค้าสละสิทธิ์เครื่องและรับเงินคืน ${refundAmount.toLocaleString()} บาท (${paymentMethod})`,
                targetId: claim.claimId,
                targetType: 'Claim',
                metadata: { claimId: claim.claimId, decision: 'refund', refundAmount, paymentMethod }
            });

            if (io) io.emit('claimUpdate', { claimId: claim.claimId, id: claim._id.toString(), warrantyId: claim.warrantyId?.toString() });
            return res.json({ success: true, claim, transaction });
        }

        return res.status(400).json({ success: false, message: 'decision ไม่ถูกต้อง' });
    } catch (err) {
        return res.status(400).json({ success: false, message: err.message });
    }
});

// Complete a claim (ลูกค้ามารับเครื่องแล้ว หรือ จัดส่งกลับ)
app.post('/api/claims/:id/complete', claimUpload.fields([
    { name: 'deviceImage', maxCount: 10 },
    { name: 'boxImage', maxCount: 10 },
    { name: 'receiptImage', maxCount: 10 },
    { name: 'customerImage', maxCount: 10 }
]), async (req, res) => {
    try {
        const claim = await Claim.findById(req.params.id);
        if (!claim) return res.status(404).json({ success: false, message: 'ไม่พบข้อมูลการเคลม' });
        if (claim.status === 'รอการตัดสินใจจากลูกค้า') {
            return res.status(400).json({ success: false, message: 'ไม่สามารถปิดงานเคลมได้เนื่องจากยังอยู่ในสถานะ รอการตัดสินใจจากลูกค้า กรุณาบันทึกการตัดสินใจของลูกค้าก่อน' });
        }

        const { returnMethod, pickupBranch, deliveryAddressType, deliveryAddressDetail } = req.body;

        const images = [];
        if (req.files) {
            ['deviceImage', 'boxImage', 'receiptImage', 'customerImage'].forEach(field => {
                if (req.files[field]) {
                    req.files[field].forEach(file => images.push(file.path));
                }
            });
        }

        claim.completedReturnMethod = returnMethod;
        let title = 'ปิดงานเคลม: ';

        if (returnMethod === 'pickup') {
            claim.completedReturnBranch = pickupBranch;
            title += `ลูกค้ามารับเครื่องที่สาขา ${pickupBranch || ''}`;
        } else if (returnMethod === 'delivery') {
            claim.completedDeliveryAddressType = deliveryAddressType;
            claim.completedDeliveryAddressDetail = deliveryAddressDetail;
            title += 'จัดส่งเรียบร้อยแล้ว';
        }

        // Determine next step number
        const nextStep = (claim.updates ? claim.updates.length : 0) + 2;

        // Update claim status to 'รับเครื่องแล้ว' automatically
        claim.status = 'รับเครื่องแล้ว';
        claim.pickupDate = new Date();

        // Add completion update
        claim.updates.push({
            step: nextStep,
            title: title,
            date: new Date(),
            cost: 0,
            images: images
        });

        await claim.save();

        // Update Warranty status back to 'normal' (active)
        await Warranty.findByIdAndUpdate(claim.warrantyId, { claimStatus: 'normal' });

        if (io) io.emit('claimUpdate', { claimId: claim.claimId, id: claim._id.toString(), warrantyId: claim.warrantyId?.toString() });

        await recordAuditLog(req, {
            module: 'TRACKING',
            actionType: 'SETTLEMENT',
            action: 'ปิดงานเคลม (ส่งมอบเครื่อง)',
            detail: `ปิดงานเคลมและส่งมอบเครื่อง รหัส ${claim.claimId} (วิธีรับ: ${returnMethod})`,
            targetId: claim.claimId,
            targetType: 'Claim',
            metadata: { claimId: claim.claimId, returnMethod, pickupBranch }
        });

        res.json({ success: true, claim });
    } catch (err) {
        res.status(400).json({ success: false, message: err.message });
    }
});

// Get public claim tracking info
app.get('/api/public/track/:claimId', async (req, res) => {
    try {
        const { claimId } = req.params;
        const claim = await Claim.findOne({ claimId });

        if (!claim) {
            return res.status(404).json({ success: false, message: 'ไม่พบข้อมูลการเคลม' });
        }

        // Calculate Remaining Balance
        let remainingBalance = 0;
        let coverageLimit = 0;

        if (claim.warrantyId) {
            const warranty = await Warranty.findById(claim.warrantyId);
            if (warranty) {
                // Calculate Total Used Amount (Sum of all claims for this warranty)
                const allClaims = await Claim.find({ warrantyId: claim.warrantyId });
                const totalUsed = allClaims.reduce((sum, c) => sum + (c.totalCost || 0), 0);

                const usedCoverage = Number.isFinite(Number(warranty.usedCoverage))
                    ? Number(warranty.usedCoverage)
                    : totalUsed;

                const maxLimit = Number(warranty.maxLimit ?? 0);
                const currentLimit = Number(warranty.currentLimit ?? 0);

                coverageLimit = currentLimit;
                remainingBalance = coverageLimit - usedCoverage;
            }
        }

        // Return only necessary public info
        const publicData = {
            claimId: claim.claimId,
            deviceModel: claim.deviceModel,
            symptoms: claim.symptoms,
            status: claim.status,
            totalCost: computeClaimRepairTotalFromUpdates(claim),
            coverageLimit: coverageLimit,
            remainingBalance: remainingBalance,
            updates: claim.updates.sort((a, b) => new Date(b.date) - new Date(a.date)), // Sort newest first
            timestamp: new Date()
        };

        res.json({ success: true, data: publicData });
    } catch (err) {
        res.status(500).json({ success: false, message: err.message });
    }
});

// Get single claim
app.get('/api/claims/:id', async (req, res) => {
    try {
        const claims = await Claim.aggregate([
            { $match: { _id: new mongoose.Types.ObjectId(req.params.id) } },
            {
                $lookup: {
                    from: 'warranties',
                    localField: 'warrantyId',
                    foreignField: '_id',
                    as: 'warrantyInfo'
                }
            },
            {
                $addFields: {
                    'imei': { $ifNull: ['$imei', { $arrayElemAt: ['$warrantyInfo.device.imei', 0] }] },
                    'serialNumber': { $ifNull: ['$serialNumber', { $arrayElemAt: ['$warrantyInfo.device.serial', 0] }] },
                    'color': { $ifNull: ['$color', { $arrayElemAt: ['$warrantyInfo.device.color', 0] }] }
                }
            },
            { $project: { warrantyInfo: 0 } }
        ]);

        if (!claims || claims.length === 0) {
            return res.status(404).json({ message: 'ไม่พบข้อมูลการเคลม' });
        }

        const claimDoc = claims[0];
        const totalRepairCost = computeClaimRepairTotalFromUpdates(claimDoc);
        claimDoc.totalCost = totalRepairCost;

        let maxLimit = 0;
        let currentLimit = 0;
        let usedByEarlierClaims = 0;

        if (claimDoc.warrantyId) {
            const w = await Warranty.findById(claimDoc.warrantyId);
            if (w) {
                maxLimit = Math.max(0, Number(w.maxLimit ?? 0));
                currentLimit = Math.max(0, Number(w.currentLimit ?? 0));

                const earlierClaims = await Claim.find({
                    warrantyId: claimDoc.warrantyId,
                    _id: { $ne: claimDoc._id },
                    createdAt: { $lt: claimDoc.createdAt || new Date() }
                }).lean();

                let rawEarlierUsed = 0;
                for (const ec of earlierClaims) {
                    if (ec.status === 'ลูกค้าสละสิทธิ์เครื่อง' || ec.customerDecision === 'รับเงินชดเชย') {
                        rawEarlierUsed += currentLimit;
                    } else {
                        rawEarlierUsed += computeClaimRepairTotalFromUpdates(ec);
                    }
                }
                usedByEarlierClaims = Math.min(currentLimit, Math.max(0, rawEarlierUsed));
            }
        }

        const coverageBeforeClaim = Math.max(0, currentLimit - usedByEarlierClaims);
        const isForfeited = claimDoc.status === 'ลูกค้าสละสิทธิ์เครื่อง' || claimDoc.customerDecision === 'รับเงินชดเชย';
        const coveredByWarranty = isForfeited ? coverageBeforeClaim : Math.min(coverageBeforeClaim, totalRepairCost);
        const totalExcess = isForfeited ? 0 : Math.max(0, totalRepairCost - coverageBeforeClaim);

        const updatesArr = Array.isArray(claimDoc.updates) ? claimDoc.updates : [];
        const paidExcessFromSteps = updatesArr.reduce((sum, u) => {
            const t = String(u?.title || '').trim();
            if (t.startsWith('ลูกค้าตกลงรับเครื่องคืนและชำระเงินส่วนต่าง')) {
                const c = Number(u?.cost || 0);
                return sum + (Number.isFinite(c) && c > 0 ? c : 0);
            }
            return sum;
        }, 0);

        let excessTransactions = [];
        if (claimDoc.policyNumber) {
            excessTransactions = await FinanceTransaction.find({
                policyNumber: claimDoc.policyNumber,
                actionType: { $in: ['ชำระค่าซ่อมส่วนต่าง', 'คืนเงินชดเชยสละสิทธิ์เครื่อง'] }
            }).sort({ createdAt: -1 }).lean();
        }

        const paidExcessFromTx = excessTransactions
            .filter(tx => tx.actionType === 'ชำระค่าซ่อมส่วนต่าง')
            .reduce((sum, tx) => sum + Math.max(0, Number(tx.netTotal || 0)), 0);

        const paidExcess = Math.max(paidExcessFromSteps, paidExcessFromTx);
        const unpaidExcess = isForfeited ? 0 : Math.max(0, totalExcess - paidExcess);
        const netRemainingCoverage = isForfeited ? 0 : Math.max(0, coverageBeforeClaim - coveredByWarranty);

        claimDoc.remainingWarranty = netRemainingCoverage.toLocaleString();
        claimDoc.excessTransactions = excessTransactions;
        claimDoc.financialBreakdown = {
            maxLimit,
            currentLimit,
            usedByEarlierClaims,
            coverageBeforeClaim,
            totalRepairCost,
            coveredByWarranty,
            totalExcess,
            paidExcess,
            unpaidExcess,
            netRemainingCoverage,
            isForfeited,
            refundAmount: Number(claimDoc.refundAmount || 0)
        };

        res.json(claimDoc);
    } catch (err) {
        res.status(500).json({ message: err.message });
    }
});

// Save signatures for a claim
app.put('/api/claims/:id/signatures', async (req, res) => {
    try {
        const { customerSignature, staffSignature, managerSignature } = req.body;
        const claim = await Claim.findByIdAndUpdate(
            req.params.id,
            { customerSignature, staffSignature, managerSignature },
            { new: true }
        );
        if (!claim) return res.status(404).json({ message: 'ไม่พบข้อมูลการเคลม' });
        res.json({ success: true, claim });
    } catch (err) {
        res.status(400).json({ message: err.message });
    }
});

// ═══════════════════════════════════════════════════════════════════
// CLAIM INVENTORY API (เมนูคลังสินค้าเคลม - รับเครื่องสละสิทธิ์จัดเก็บ)
// ═══════════════════════════════════════════════════════════════════

const CLAIM_INVENTORY_STATUS_LABELS = {
    pending_storage: 'รอจัดเก็บ',
    in_stock: 'อยู่ในคลัง',
    repairing_or_parts: 'ส่งซ่อมต่อ/แยกอะไหล่',
    disposed: 'จำหน่ายออกแล้ว'
};

async function generateClaimInventoryCode() {
    const now = new Date();
    const y = now.getFullYear();
    const m = String(now.getMonth() + 1).padStart(2, '0');
    const prefix = `CI-${y}${m}-`;
    const latest = await ClaimInventory.findOne({ inventoryCode: new RegExp(`^${prefix}`) })
        .sort({ inventoryCode: -1 })
        .lean();
    let nextNum = 1;
    if (latest && latest.inventoryCode) {
        const suffix = parseInt(String(latest.inventoryCode).replace(prefix, ''), 10);
        if (Number.isFinite(suffix) && suffix >= 1) nextNum = suffix + 1;
    }
    return `${prefix}${String(nextNum).padStart(4, '0')}`;
}

function buildClaimInventoryQuery(query = {}) {
    const { search, status, location, startDate, endDate } = query;
    const andConditions = [];

    if (status && status !== 'all') {
        andConditions.push({ status: String(status) });
    }
    if (location && location !== 'all') {
        andConditions.push({ storageLocation: String(location) });
    }
    if (startDate || endDate) {
        const dateCond = {};
        if (startDate) dateCond.$gte = new Date(String(startDate));
        if (endDate) dateCond.$lte = new Date(String(endDate) + 'T23:59:59.999Z');
        andConditions.push({ receivedDate: dateCond });
    }
    if (search && String(search).trim()) {
        const regex = new RegExp(String(search).trim().replace(/[.*+?^${}()|[\]\\]/g, '\\$&'), 'i');
        andConditions.push({
            $or: [
                { inventoryCode: regex },
                { claimId: regex },
                { policyNumber: regex },
                { deviceModel: regex },
                { deviceType: regex },
                { color: regex },
                { capacity: regex },
                { imei: regex },
                { serialNumber: regex },
                { customerName: regex },
                { customerPhone: regex },
                { storageLocation: regex },
                { storageShelf: regex },
                { symptoms: regex },
                { conditionNote: regex },
                { notes: regex },
                { receivedBy: regex },
                { disposalRecipient: regex }
            ]
        });
    }
    return andConditions.length > 0 ? { $and: andConditions } : {};
}

// 1. สรุปภาพรวมคลังสินค้าเคลม + นับเคสสละสิทธิ์ที่ยังไม่รับเข้าคลัง
app.get('/api/claim-inventory/summary', async (req, res) => {
    try {
        const [agg, linkedClaimIds, distinctLocations] = await Promise.all([
            ClaimInventory.aggregate([
                {
                    $group: {
                        _id: null,
                        totalCount: { $sum: 1 },
                        pendingStorageCount: { $sum: { $cond: [{ $eq: ['$status', 'pending_storage'] }, 1, 0] } },
                        inStockCount: { $sum: { $cond: [{ $eq: ['$status', 'in_stock'] }, 1, 0] } },
                        repairingOrPartsCount: { $sum: { $cond: [{ $eq: ['$status', 'repairing_or_parts'] }, 1, 0] } },
                        disposedCount: { $sum: { $cond: [{ $eq: ['$status', 'disposed'] }, 1, 0] } },
                        totalRefundValue: { $sum: { $ifNull: ['$refundAmount', 0] } },
                        totalDisposalValue: { $sum: { $ifNull: ['$disposalAmount', 0] } }
                    }
                }
            ]),
            ClaimInventory.distinct('claimRefId', { claimRefId: { $ne: null } }),
            ClaimInventory.distinct('storageLocation', { storageLocation: { $nin: ['', null] } })
        ]);

        const unreceivedForfeitedCount = await Claim.countDocuments({
            status: 'ลูกค้าสละสิทธิ์เครื่อง',
            _id: { $nin: linkedClaimIds || [] }
        });

        const s = agg[0] || {
            totalCount: 0,
            pendingStorageCount: 0,
            inStockCount: 0,
            repairingOrPartsCount: 0,
            disposedCount: 0,
            totalRefundValue: 0,
            totalDisposalValue: 0
        };

        res.json({
            success: true,
            summary: {
                ...s,
                unreceivedForfeitedCount,
                distinctLocations: (distinctLocations || []).filter(Boolean).sort()
            }
        });
    } catch (err) {
        console.error('GET /api/claim-inventory/summary error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// 2. รายการเคสเคลมที่ลูกค้าสละสิทธิ์แล้ว แต่ยังไม่ได้รับเข้าคลังสินค้าเคลม
app.get('/api/claim-inventory/pending-claims', async (req, res) => {
    try {
        const linkedClaimIds = await ClaimInventory.distinct('claimRefId', { claimRefId: { $ne: null } });

        const pendingClaims = await Claim.aggregate([
            {
                $match: {
                    status: 'ลูกค้าสละสิทธิ์เครื่อง',
                    _id: { $nin: linkedClaimIds || [] }
                }
            },
            { $sort: { updatedAt: -1, createdAt: -1 } },
            {
                $lookup: {
                    from: 'warranties',
                    localField: 'warrantyId',
                    foreignField: '_id',
                    as: 'warrantyInfo'
                }
            },
            {
                $addFields: {
                    policyNumber: { $ifNull: ['$policyNumber', { $arrayElemAt: ['$warrantyInfo.policyNumber', 0] }] },
                    deviceType: { $ifNull: [{ $arrayElemAt: ['$warrantyInfo.device.type', 0] }, ''] },
                    capacity: { $ifNull: [{ $arrayElemAt: ['$warrantyInfo.device.capacity', 0] }, ''] },
                    color: { $ifNull: ['$color', { $arrayElemAt: ['$warrantyInfo.device.color', 0] }] },
                    imei: { $ifNull: ['$imei', { $arrayElemAt: ['$warrantyInfo.device.imei', 0] }] },
                    serialNumber: { $ifNull: ['$serialNumber', { $arrayElemAt: ['$warrantyInfo.device.serial', 0] }] },
                    shopName: { $ifNull: ['$claimShopName', { $arrayElemAt: ['$warrantyInfo.shopName', 0] }] }
                }
            },
            { $project: { warrantyInfo: 0 } }
        ]);

        res.json({ success: true, data: pendingClaims });
    } catch (err) {
        console.error('GET /api/claim-inventory/pending-claims error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// 3. ส่งออก Excel รายการคลังสินค้าเคลม
app.get('/api/claim-inventory/export/excel', async (req, res) => {
    try {
        const match = buildClaimInventoryQuery(req.query);
        const items = await ClaimInventory.find(match).sort({ receivedDate: -1, createdAt: -1 }).lean();

        const workbook = new ExcelJS.Workbook();
        workbook.creator = 'EasyCare';
        workbook.created = new Date();

        const ws = workbook.addWorksheet('คลังสินค้าเคลม');
        ws.columns = [
            { header: 'ลำดับ', key: 'no', width: 8 },
            { header: 'รหัสคลัง', key: 'inventoryCode', width: 18 },
            { header: 'วันที่รับเข้าคลัง', key: 'receivedDate', width: 16 },
            { header: 'รหัสเคลม', key: 'claimId', width: 16 },
            { header: 'เลขกรมธรรม์', key: 'policyNumber', width: 18 },
            { header: 'ประเภท', key: 'deviceType', width: 14 },
            { header: 'รุ่นสินค้า', key: 'deviceModel', width: 24 },
            { header: 'สี', key: 'color', width: 14 },
            { header: 'ความจุ', key: 'capacity', width: 12 },
            { header: 'IMEI', key: 'imei', width: 20 },
            { header: 'Serial Number', key: 'serialNumber', width: 18 },
            { header: 'อาการเสียเดิม', key: 'symptoms', width: 26 },
            { header: 'สภาพเครื่อง/อุปกรณ์เสริม', key: 'conditionAndAcc', width: 28 },
            { header: 'ที่อยู่จัดเก็บ', key: 'storageLocation', width: 26 },
            { header: 'โซน / ชั้น / กล่อง', key: 'storageShelf', width: 18 },
            { header: 'สถานะ', key: 'statusLabel', width: 20 },
            { header: 'ยอดคืนเงินลูกค้า (บาท)', key: 'refundAmount', width: 20 },
            { header: 'มูลค่าจำหน่ายคืน (บาท)', key: 'disposalAmount', width: 20 },
            { header: 'ผู้รับต่อ/ผู้ซื้อ', key: 'disposalRecipient', width: 20 },
            { header: 'ชื่อลูกค้าเดิม', key: 'customerName', width: 22 },
            { header: 'หมายเหตุ', key: 'notes', width: 32 },
            { header: 'ผู้รับเข้าคลัง', key: 'receivedBy', width: 18 }
        ];
        ws.getRow(1).font = { bold: true, color: { argb: 'FFFFFFFF' } };
        ws.getRow(1).fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FF0D9488' } };

        items.forEach((it, idx) => {
            const condParts = [it.conditionNote, it.accessories ? `อุปกรณ์: ${it.accessories}` : ''].filter(Boolean);
            ws.addRow({
                no: idx + 1,
                inventoryCode: it.inventoryCode || '-',
                receivedDate: it.receivedDate ? new Date(it.receivedDate) : null,
                claimId: it.claimId || '-',
                policyNumber: it.policyNumber || '-',
                deviceType: it.deviceType || '-',
                deviceModel: it.deviceModel || '-',
                color: it.color || '-',
                capacity: it.capacity || '-',
                imei: it.imei || '-',
                serialNumber: it.serialNumber || '-',
                symptoms: it.symptoms || '-',
                conditionAndAcc: condParts.join(' | ') || '-',
                storageLocation: it.storageLocation || '-',
                storageShelf: it.storageShelf || '-',
                statusLabel: CLAIM_INVENTORY_STATUS_LABELS[it.status] || it.status || '-',
                refundAmount: Number(it.refundAmount || 0),
                disposalAmount: Number(it.disposalAmount || 0),
                disposalRecipient: it.disposalRecipient || '-',
                customerName: it.customerName || '-',
                notes: it.notes || '-',
                receivedBy: it.receivedBy || it.recordedBy || '-'
            });
        });

        ws.getColumn('receivedDate').numFmt = 'dd/mm/yyyy';
        ws.getColumn('refundAmount').numFmt = '#,##0.00';
        ws.getColumn('disposalAmount').numFmt = '#,##0.00';

        // Sheet 2: สรุปคลังสินค้าเคลม
        const wsSum = workbook.addWorksheet('สรุปคลังสินค้าเคลม');
        wsSum.columns = [
            { header: 'รายการสรุป', key: 'label', width: 38 },
            { header: 'จำนวน', key: 'value', width: 20 }
        ];
        wsSum.getRow(1).font = { bold: true, color: { argb: 'FFFFFFFF' } };
        wsSum.getRow(1).fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FF0D9488' } };

        const countBy = (st) => items.filter(x => x.status === st).length;
        const sumRefund = items.reduce((acc, x) => acc + Number(x.refundAmount || 0), 0);
        const sumDisposal = items.reduce((acc, x) => acc + Number(x.disposalAmount || 0), 0);

        wsSum.addRow({ label: 'จำนวนเครื่องทั้งหมดตามตัวกรอง (เครื่อง)', value: items.length });
        wsSum.addRow({ label: 'รอจัดเก็บ (เครื่อง)', value: countBy('pending_storage') });
        wsSum.addRow({ label: 'อยู่ในคลัง (เครื่อง)', value: countBy('in_stock') });
        wsSum.addRow({ label: 'ส่งซ่อมต่อ/แยกอะไหล่ (เครื่อง)', value: countBy('repairing_or_parts') });
        wsSum.addRow({ label: 'จำหน่ายออกแล้ว (เครื่อง)', value: countBy('disposed') });
        wsSum.addRow({ label: 'มูลค่าชดเชยลูกค้าสะสม (บาท)', value: sumRefund });
        wsSum.addRow({ label: 'มูลค่าจำหน่ายคืนสะสม (บาท)', value: sumDisposal });
        wsSum.getColumn('value').numFmt = '#,##0.00';

        const fileName = `claim_inventory_${new Date().toISOString().split('T')[0]}.xlsx`;
        res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
        res.setHeader('Content-Disposition', `attachment; filename="${fileName}"`);
        await workbook.xlsx.write(res);
        res.end();
    } catch (err) {
        console.error('GET /api/claim-inventory/export/excel error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// 4. ดึงรายการสินค้าในคลังสินค้าเคลม (รองรับตัวกรอง)
app.get('/api/claim-inventory', async (req, res) => {
    try {
        const match = buildClaimInventoryQuery(req.query);
        const items = await ClaimInventory.find(match).sort({ receivedDate: -1, createdAt: -1 }).lean();
        res.json({ success: true, data: items });
    } catch (err) {
        console.error('GET /api/claim-inventory error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// 5. ดึงรายละเอียดรายการเดียว
app.get('/api/claim-inventory/:id', async (req, res) => {
    try {
        const item = await ClaimInventory.findById(req.params.id).lean();
        if (!item) return res.status(404).json({ success: false, message: 'ไม่พบข้อมูลสินค้าในคลังเคลม' });
        res.json({ success: true, data: item });
    } catch (err) {
        console.error('GET /api/claim-inventory/:id error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// 6. บันทึกรับเครื่องเข้าคลังสินค้าเคลม
app.post('/api/claim-inventory', async (req, res) => {
    try {
        const body = req.body || {};
        const deviceModel = String(body.deviceModel || '').trim();
        if (!deviceModel) {
            return res.status(400).json({ success: false, message: 'กรุณาระบุรุ่นสินค้า' });
        }

        let claimRefId = body.claimRefId || null;
        if (claimRefId) {
            const exists = await ClaimInventory.findOne({ claimRefId }).lean();
            if (exists) {
                return res.status(400).json({
                    success: false,
                    message: `เครื่องจากเคสเคลมนี้ถูกรับเข้าคลังแล้ว (รหัสคลัง: ${exists.inventoryCode})`
                });
            }
        }

        const inventoryCode = await generateClaimInventoryCode();
        const validStatuses = ['pending_storage', 'in_stock', 'repairing_or_parts', 'disposed'];
        const storageLocation = String(body.storageLocation || '').trim();
        const storageShelf = String(body.storageShelf || '').trim();
        const defaultStatus = storageLocation ? 'in_stock' : 'pending_storage';
        const status = validStatuses.includes(body.status) ? body.status : defaultStatus;
        const staffName = String(body.staffName || body.recordedBy || body.receivedBy || 'System').trim() || 'System';
        const receivedBy = String(body.receivedBy || staffName).trim();
        const images = Array.isArray(body.images) ? body.images.filter(Boolean) : [];
        const locSummary = [storageLocation, storageShelf].filter(Boolean).join(' / ') || 'ยังไม่ระบุที่อยู่จัดเก็บ';

        const created = await ClaimInventory.create({
            inventoryCode,
            sourceType: claimRefId ? 'claim' : 'manual',
            claimRefId: claimRefId || null,
            claimId: String(body.claimId || '').trim(),
            policyNumber: String(body.policyNumber || '').trim(),
            customerName: String(body.customerName || '').trim(),
            customerPhone: String(body.customerPhone || '').trim(),
            claimShopName: String(body.claimShopName || '').trim(),
            refundAmount: Math.max(0, Number(body.refundAmount || 0) || 0),
            deviceType: String(body.deviceType || '').trim(),
            deviceModel,
            color: String(body.color || '').trim(),
            capacity: String(body.capacity || '').trim(),
            imei: String(body.imei || '').trim(),
            serialNumber: String(body.serialNumber || '').trim(),
            symptoms: String(body.symptoms || '').trim(),
            conditionNote: String(body.conditionNote || '').trim(),
            accessories: String(body.accessories || '').trim(),
            storageLocation,
            storageShelf,
            status,
            receivedDate: body.receivedDate ? new Date(body.receivedDate) : new Date(),
            receivedBy,
            disposalType: String(body.disposalType || '').trim(),
            disposalAmount: Math.max(0, Number(body.disposalAmount || 0) || 0),
            disposalRecipient: String(body.disposalRecipient || '').trim(),
            disposalDate: body.disposalDate ? new Date(body.disposalDate) : (status === 'disposed' ? new Date() : null),
            notes: String(body.notes || '').trim(),
            images,
            movementHistory: [{
                date: body.receivedDate ? new Date(body.receivedDate) : new Date(),
                action: 'รับเครื่องเข้าคลัง',
                fromLocation: body.claimShopName ? `เคสเคลม (${body.claimShopName})` : 'ภายนอก / รับเข้าใหม่',
                toLocation: locSummary,
                fromStatus: '',
                toStatus: status,
                note: String(body.notes || body.conditionNote || 'บันทึกรับเครื่องเข้าคลังสินค้าเคลม').trim(),
                recordedBy: staffName
            }],
            recordedBy: staffName
        });

        await recordAuditLog(req, {
            module: 'CLAIM_INVENTORY',
            actionType: 'CREATE',
            action: 'รับเครื่องเข้าคลังสินค้าเคลม',
            detail: `รับเครื่อง ${created.deviceModel} (${created.inventoryCode}${created.claimId ? ` / เคลม ${created.claimId}` : ''}) เก็บที่: ${locSummary} สถานะ: ${CLAIM_INVENTORY_STATUS_LABELS[status] || status}`,
            targetId: created.inventoryCode,
            targetType: 'ClaimInventory',
            metadata: { inventoryCode: created.inventoryCode, claimId: created.claimId, deviceModel: created.deviceModel, storageLocation, status }
        });

        res.status(201).json({ success: true, data: created });
    } catch (err) {
        console.error('POST /api/claim-inventory error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// 7. แก้ไขรายละเอียด / ย้ายที่อยู่จัดเก็บ / เปลี่ยนสถานะ
app.put('/api/claim-inventory/:id', async (req, res) => {
    try {
        const item = await ClaimInventory.findById(req.params.id);
        if (!item) return res.status(404).json({ success: false, message: 'ไม่พบข้อมูลสินค้าในคลังเคลม' });

        const body = req.body || {};
        const staffName = String(body.staffName || body.recordedBy || 'System').trim() || 'System';
        const oldLocationSummary = [item.storageLocation, item.storageShelf].filter(Boolean).join(' / ') || 'ยังไม่ระบุ';
        const oldStatus = item.status;

        const validStatuses = ['pending_storage', 'in_stock', 'repairing_or_parts', 'disposed'];

        if (body.deviceModel !== undefined) {
            const dm = String(body.deviceModel).trim();
            if (!dm) return res.status(400).json({ success: false, message: 'กรุณาระบุรุ่นสินค้า' });
            item.deviceModel = dm;
        }
        if (body.deviceType !== undefined) item.deviceType = String(body.deviceType).trim();
        if (body.color !== undefined) item.color = String(body.color).trim();
        if (body.capacity !== undefined) item.capacity = String(body.capacity).trim();
        if (body.imei !== undefined) item.imei = String(body.imei).trim();
        if (body.serialNumber !== undefined) item.serialNumber = String(body.serialNumber).trim();
        if (body.claimId !== undefined) item.claimId = String(body.claimId).trim();
        if (body.policyNumber !== undefined) item.policyNumber = String(body.policyNumber).trim();
        if (body.customerName !== undefined) item.customerName = String(body.customerName).trim();
        if (body.customerPhone !== undefined) item.customerPhone = String(body.customerPhone).trim();
        if (body.claimShopName !== undefined) item.claimShopName = String(body.claimShopName).trim();
        if (body.refundAmount !== undefined) item.refundAmount = Math.max(0, Number(body.refundAmount || 0) || 0);
        if (body.symptoms !== undefined) item.symptoms = String(body.symptoms).trim();
        if (body.conditionNote !== undefined) item.conditionNote = String(body.conditionNote).trim();
        if (body.accessories !== undefined) item.accessories = String(body.accessories).trim();
        if (body.storageLocation !== undefined) item.storageLocation = String(body.storageLocation).trim();
        if (body.storageShelf !== undefined) item.storageShelf = String(body.storageShelf).trim();
        if (body.status !== undefined && validStatuses.includes(body.status)) item.status = body.status;
        if (body.receivedDate !== undefined && body.receivedDate) item.receivedDate = new Date(body.receivedDate);
        if (body.receivedBy !== undefined) item.receivedBy = String(body.receivedBy).trim();
        if (body.disposalType !== undefined) item.disposalType = String(body.disposalType).trim();
        if (body.disposalAmount !== undefined) item.disposalAmount = Math.max(0, Number(body.disposalAmount || 0) || 0);
        if (body.disposalRecipient !== undefined) item.disposalRecipient = String(body.disposalRecipient).trim();
        if (body.disposalDate !== undefined) {
            item.disposalDate = body.disposalDate ? new Date(body.disposalDate) : null;
        } else if (item.status === 'disposed' && !item.disposalDate) {
            item.disposalDate = new Date();
        }
        if (body.notes !== undefined) item.notes = String(body.notes).trim();
        if (Array.isArray(body.images)) item.images = body.images.filter(Boolean);

        const newLocationSummary = [item.storageLocation, item.storageShelf].filter(Boolean).join(' / ') || 'ยังไม่ระบุ';
        const locationChanged = oldLocationSummary !== newLocationSummary;
        const statusChanged = oldStatus !== item.status;
        const movementNote = String(body.movementNote || '').trim();

        if (locationChanged || statusChanged || movementNote) {
            let actionLabel = 'อัปเดตข้อมูลสินค้า';
            if (locationChanged && statusChanged) actionLabel = 'ย้ายที่อยู่จัดเก็บ & เปลี่ยนสถานะ';
            else if (locationChanged) actionLabel = 'ย้ายที่อยู่จัดเก็บ';
            else if (statusChanged) actionLabel = 'เปลี่ยนสถานะสินค้า';

            item.movementHistory.push({
                date: new Date(),
                action: actionLabel,
                fromLocation: oldLocationSummary,
                toLocation: newLocationSummary,
                fromStatus: oldStatus,
                toStatus: item.status,
                note: movementNote || (statusChanged && item.status === 'disposed'
                    ? `${item.disposalType || 'จำหน่ายออก'}${item.disposalRecipient ? ` ให้ ${item.disposalRecipient}` : ''}${item.disposalAmount > 0 ? ` (${item.disposalAmount.toLocaleString()} บาท)` : ''}`
                    : (body.notes !== undefined ? String(body.notes).trim() : '')),
                recordedBy: staffName
            });
        }

        await item.save();

        await recordAuditLog(req, {
            module: 'CLAIM_INVENTORY',
            actionType: 'UPDATE',
            action: 'แก้ไขข้อมูลคลังสินค้าเคลม',
            detail: `อัปเดต ${item.inventoryCode} (${item.deviceModel}) ที่เก็บ: ${newLocationSummary} สถานะ: ${CLAIM_INVENTORY_STATUS_LABELS[item.status] || item.status}`,
            targetId: item.inventoryCode,
            targetType: 'ClaimInventory',
            metadata: { inventoryCode: item.inventoryCode, oldStatus, newStatus: item.status, oldLocationSummary, newLocationSummary }
        });

        res.json({ success: true, data: item });
    } catch (err) {
        console.error('PUT /api/claim-inventory/:id error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// 8. ลบรายการออกจากคลังสินค้าเคลม
app.delete('/api/claim-inventory/:id', async (req, res) => {
    try {
        const item = await ClaimInventory.findByIdAndDelete(req.params.id);
        if (!item) return res.status(404).json({ success: false, message: 'ไม่พบข้อมูลสินค้าในคลังเคลม' });

        await recordAuditLog(req, {
            module: 'CLAIM_INVENTORY',
            actionType: 'DELETE',
            action: 'ลบรายการคลังสินค้าเคลม',
            detail: `ลบรายการ ${item.inventoryCode} (${item.deviceModel}${item.claimId ? ` / เคลม ${item.claimId}` : ''}) ออกจากคลังสินค้าเคลม`,
            targetId: item.inventoryCode,
            targetType: 'ClaimInventory',
            metadata: { inventoryCode: item.inventoryCode, claimId: item.claimId, deviceModel: item.deviceModel }
        });

        res.json({ success: true, message: 'ลบรายการออกจากคลังสินค้าเคลมเรียบร้อยแล้ว' });
    } catch (err) {
        console.error('DELETE /api/claim-inventory/:id error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// Member API Routes

// Get all members
app.get('/api/members', async (req, res) => {
    try {
        const members = await Member.find().sort({ createdAt: -1 }).lean();

        const cutoff = new Date(Date.now() - (5 * 24 * 60 * 60 * 1000));
        const overdueWarranties = await Warranty.find({
            'payment.method': 'Installment',
            'payment.schedule': {
                $elemMatch: {
                    status: 'Pending',
                    dueDate: { $lt: cutoff }
                }
            }
        })
            .select({ memberId: 1, policyNumber: 1, payment: 1 })
            .lean();

        const reasonsByMemberId = new Map();
        for (const w of overdueWarranties) {
            const mId = String(w.memberId || '');
            if (!mId) continue;
            const schedule = (w && w.payment && Array.isArray(w.payment.schedule)) ? w.payment.schedule : [];
            for (const s of schedule) {
                const due = s && s.dueDate ? new Date(s.dueDate) : null;
                if (!due) continue;
                if (s.status === 'Pending' && due < cutoff) {
                    const daysOverdue = Math.floor((Date.now() - due.getTime()) / 86400000);
                    const arr = reasonsByMemberId.get(mId) || [];
                    arr.push({
                        type: 'installment_overdue',
                        policyNumber: w.policyNumber || '-',
                        installmentNo: s.installmentNo,
                        dueDate: s.dueDate,
                        daysOverdue
                    });
                    reasonsByMemberId.set(mId, arr);
                }
            }
        }

        const enriched = members.map(m => {
            const reasons = reasonsByMemberId.get(String(m.memberId || '')) || [];
            return {
                ...m,
                memberStatus: reasons.length > 0 ? 'ไม่ปกติ' : 'ปกติ',
                blacklistReasons: reasons
            };
        });

        res.json(enriched);
    } catch (err) {
        res.status(500).json({ message: err.message });
    }
});

// Helper to ensure dates are saved in A.D. (ค.ศ.) if sent in B.E. (พ.ศ.)
const sanitizeDateToAD = (val) => {
    if (!val) return val;
    if (typeof val === 'string') {
        const isoMatch = val.match(/^(\d{4})-(\d{1,2})-(\d{1,2})/);
        if (isoMatch) {
            let y = parseInt(isoMatch[1], 10);
            if (y > 2400) {
                y -= 543;
                return `${y}-${isoMatch[2]}-${isoMatch[3]}`;
            }
        }
    }
    return val;
};

// Create new member
app.post('/api/members', async (req, res) => {
    try {
        const { phone, citizenId, postalCode } = req.body;

        const normalizeDigits = (v) => String(v || '').replace(/\D/g, '');
        const phoneDigits = normalizeDigits(phone);
        const postalDigits = normalizeDigits(postalCode);

        if (!phoneDigits || phoneDigits.length !== 10) {
            return res.status(400).json({ success: false, message: 'กรุณากรอกเบอร์โทรศัพท์เป็นตัวเลข 10 หลัก' });
        }
        if (postalDigits && postalDigits.length !== 5) {
            return res.status(400).json({ success: false, message: 'กรุณากรอกรหัสไปรษณีย์เป็นตัวเลข 5 หลัก' });
        }

        if (citizenId) {
            const existingCitizen = await Member.findOne({ citizenId });
            if (existingCitizen) {
                return res.status(400).json({ success: false, message: 'เลขบัตรประชาชนนี้ถูกใช้งานแล้ว' });
            }
        }

        const existingMember = await Member.findOne({ phone: phoneDigits });
        if (existingMember) {
            return res.status(400).json({ success: false, message: 'เบอร์โทรศัพท์นี้ถูกใช้งานแล้ว' });
        }

        if (req.body.birthdate) req.body.birthdate = sanitizeDateToAD(req.body.birthdate);
        if (req.body.expiryDate) req.body.expiryDate = sanitizeDateToAD(req.body.expiryDate);

        // Generate Unique Member ID: SMCxxxxxx
        let memberId;
        let isUnique = false;
        while (!isUnique) {
            const randomNum = Math.floor(100000 + Math.random() * 900000); // 6 digits
            memberId = `SMC${randomNum}`;
            const existingId = await Member.findOne({ memberId });
            if (!existingId) isUnique = true;
        }

        // Determine staff who created the member
        let creatorStaffName = req.body.createdBy;
        if (!creatorStaffName && req.headers['x-staff-name']) {
            try {
                creatorStaffName = decodeURIComponent(req.headers['x-staff-name']);
            } catch (_) {
                creatorStaffName = req.headers['x-staff-name'];
            }
        }
        if (!creatorStaffName && req.body.staffName) {
            creatorStaffName = req.body.staffName;
        }
        if (!creatorStaffName) {
            creatorStaffName = 'Admin';
        }

        const newMember = new Member({
            ...req.body,
            phone: phoneDigits,
            postalCode: postalDigits || req.body.postalCode,
            memberId,
            createdBy: creatorStaffName
        });
        await newMember.save();

        await recordAuditLog(req, {
            module: 'MEMBERS',
            actionType: 'CREATE',
            action: 'เพิ่มสมาชิกใหม่',
            detail: `เพิ่มสมาชิกใหม่: ${newMember.firstName || ''} ${newMember.lastName || ''} (รหัส: ${newMember.memberId}, เบอร์: ${newMember.phone})`,
            targetId: newMember.memberId,
            targetType: 'Member',
            metadata: { memberId: newMember.memberId, name: `${newMember.firstName || ''} ${newMember.lastName || ''}`, phone: newMember.phone }
        });

        res.status(201).json({ success: true, member: newMember });
    } catch (err) {
        res.status(400).json({ success: false, message: err.message });
    }
});

// Lookup members by phone, memberId, or Name (Partial match) or get all members if query is empty
app.get('/api/members/lookup', async (req, res) => {
    try {
        const { query } = req.query;
        let membersQuery = {};
        if (query && query.trim()) {
            const searchRegex = new RegExp(query.trim(), 'i');
            membersQuery = {
                $or: [
                    { phone: searchRegex },
                    { memberId: searchRegex },
                    { citizenId: searchRegex },
                    { firstName: searchRegex },
                    { lastName: searchRegex }
                ]
            };
        }

        const members = await Member.find(membersQuery)
            .sort({ createdAt: -1 })
            .lean();

        const memberIds = members.map(m => String(m.memberId)).filter(Boolean);
        const cutoff = new Date(Date.now() - (5 * 24 * 60 * 60 * 1000));
        let overdueMemberSet = new Set();
        if (memberIds.length > 0) {
            const overdueWarranties = await Warranty.find({
                memberId: { $in: memberIds },
                'payment.method': 'Installment',
                'payment.schedule': {
                    $elemMatch: {
                        status: 'Pending',
                        dueDate: { $lt: cutoff }
                    }
                }
            }).select({ memberId: 1 }).lean();
            overdueMemberSet = new Set(overdueWarranties.map(w => String(w.memberId)));
        }

        const enriched = members.map(m => ({
            ...m,
            memberStatus: overdueMemberSet.has(String(m.memberId)) ? 'ไม่ปกติ' : 'ปกติ'
        }));

        res.json({ success: true, members: enriched });
    } catch (err) {
        res.status(500).json({ success: false, message: err.message });
    }
});

// Get single member
app.get('/api/members/:id', async (req, res) => {
    try {
        const member = await Member.findById(req.params.id).lean();
        if (!member) return res.status(404).json({ success: false, message: 'ไม่พบข้อมูลสมาชิก' });

        const reasons = await getMemberBlacklistReasonsByMemberId(member.memberId);

        res.json({
            ...member,
            memberStatus: reasons.length > 0 ? 'ไม่ปกติ' : 'ปกติ',
            blacklistReasons: reasons
        });
    } catch (err) {
        res.status(500).json({ success: false, message: err.message });
    }
});

// Member fields mapping for edit history and diff auditing
const MEMBER_FIELD_CONFIG = [
    { field: 'prefix', label: 'คำนำหน้า' },
    { field: 'firstName', label: 'ชื่อ (TH)' },
    { field: 'lastName', label: 'นามสกุล (TH)' },
    { field: 'firstNameEn', label: 'First Name (EN)' },
    { field: 'lastNameEn', label: 'Last Name (EN)' },
    { field: 'gender', label: 'เพศ' },
    { field: 'phone', label: 'เบอร์โทรศัพท์' },
    { field: 'citizenId', label: 'เลขบัตรประชาชน' },
    { field: 'birthdate', label: 'วันเกิด', type: 'date' },
    { field: 'expiryDate', label: 'วันหมดอายุบัตรประชาชน', type: 'date' },
    { field: 'idCardAddress', label: 'ที่อยู่ตามบัตร' },
    { field: 'shippingAddress', label: 'ที่อยู่จัดส่ง' },
    { field: 'postalCode', label: 'รหัสไปรษณีย์' },
    { field: 'facebook', label: 'ชื่อ Facebook' },
    { field: 'facebookLink', label: 'ลิงก์ Facebook' },
    { field: 'knowFrom', label: 'รู้จัก Easy.Care จากไหน' },
    { field: 'knowFromOther', label: 'ข้อมูลเพิ่มเติม (รู้จักจากไหน)' },
    { field: 'memberStatus', label: 'สถานะสมาชิก' }
];

const MEMBER_FIELD_LABEL_MAP = MEMBER_FIELD_CONFIG.reduce((acc, cur) => {
    acc[cur.field] = cur.label;
    return acc;
}, {});

function computeMemberDiff(oldMember, updateData) {
    const changes = [];
    if (!oldMember) return changes;

    for (const item of MEMBER_FIELD_CONFIG) {
        const { field, label, type } = item;
        if (updateData[field] === undefined) continue;

        const oldVal = oldMember[field];
        const newVal = updateData[field];

        if (type === 'date') {
            const oldDateStr = oldVal ? new Date(oldVal).toISOString().split('T')[0] : '';
            const newDateStr = newVal ? new Date(newVal).toISOString().split('T')[0] : '';
            if (oldDateStr !== newDateStr) {
                const formatD = (d) => {
                    if (!d) return '-';
                    const dt = new Date(d);
                    return isNaN(dt.getTime()) ? '-' : dt.toLocaleDateString('th-TH', { year: 'numeric', month: 'short', day: 'numeric' });
                };
                changes.push({
                    field,
                    label,
                    before: formatD(oldVal),
                    after: formatD(newVal)
                });
            }
        } else {
            const oldStr = String(oldVal ?? '').trim();
            const newStr = String(newVal ?? '').trim();
            if (oldStr !== newStr) {
                changes.push({
                    field,
                    label,
                    before: oldStr || '-',
                    after: newStr || '-'
                });
            }
        }
    }
    return changes;
}

// Update member
app.put('/api/members/:id', async (req, res) => {
    try {
        const oldMember = await Member.findById(req.params.id);
        if (!oldMember) return res.status(404).json({ success: false, message: 'ไม่พบข้อมูลสมาชิก' });

        const { phone, citizenId, postalCode } = req.body;

        const normalizeDigits = (v) => String(v || '').replace(/\D/g, '');
        const phoneDigits = normalizeDigits(phone);
        const postalDigits = normalizeDigits(postalCode);

        if (!phoneDigits || phoneDigits.length !== 10) {
            return res.status(400).json({ success: false, message: 'กรุณากรอกเบอร์โทรศัพท์เป็นตัวเลข 10 หลัก' });
        }
        if (postalDigits && postalDigits.length !== 5) {
            return res.status(400).json({ success: false, message: 'กรุณากรอกรหัสไปรษณีย์เป็นตัวเลข 5 หลัก' });
        }

        // Check if phone unique but not current member
        const existingMember = await Member.findOne({ phone: phoneDigits, _id: { $ne: req.params.id } });
        if (existingMember) {
            return res.status(400).json({ success: false, message: 'เบอร์โทรศัพท์นี้ถูกใช้งานโดยสมาชิกท่านอื่นแล้ว' });
        }

        if (citizenId) {
            const existingCitizen = await Member.findOne({ citizenId, _id: { $ne: req.params.id } });
            if (existingCitizen) {
                return res.status(400).json({ success: false, message: 'เลขบัตรประชาชนนี้ถูกใช้งานโดยสมาชิกท่านอื่นแล้ว' });
            }
        }

        if (req.body.birthdate) req.body.birthdate = sanitizeDateToAD(req.body.birthdate);
        if (req.body.expiryDate) req.body.expiryDate = sanitizeDateToAD(req.body.expiryDate);

        const updateData = { ...req.body, phone: phoneDigits, postalCode: postalDigits || req.body.postalCode };
        if (oldMember && oldMember.createdBy && !req.body.createdBy) {
            updateData.createdBy = oldMember.createdBy;
        }

        delete updateData._id;
        delete updateData.editHistory;

        // Compute changes diff
        const changes = computeMemberDiff(oldMember, updateData);

        // Resolve staff identity
        let staffName = 'ไม่ระบุ';
        if (req.headers['x-staff-name']) {
            try {
                staffName = decodeURIComponent(req.headers['x-staff-name']);
            } catch (_) {
                staffName = req.headers['x-staff-name'];
            }
        } else if (req.body.staffName || req.body.recordedBy) {
            staffName = req.body.staffName || req.body.recordedBy;
        }

        const role = req.headers['x-user-role'] || req.body.role || '-';
        const username = req.headers['x-staff-username'] || req.body.username || '';

        const updateOps = { $set: updateData };

        if (changes.length > 0) {
            const historyEntry = {
                changedAt: new Date(),
                changedBy: staffName,
                username: username,
                role: role,
                changes: changes.map(c => ({
                    field: c.field,
                    label: c.label,
                    before: c.before,
                    after: c.after
                }))
            };
            updateOps.$push = {
                editHistory: {
                    $each: [historyEntry],
                    $position: 0
                }
            };
        }

        const updatedMember = await Member.findByIdAndUpdate(
            req.params.id,
            updateOps,
            { new: true }
        );
        if (!updatedMember) return res.status(404).json({ success: false, message: 'ไม่พบข้อมูลสมาชิก' });

        if (changes.length > 0) {
            const changedFieldsSummary = changes.map(c => c.label).join(', ');
            await recordAuditLog(req, {
                module: 'MEMBERS',
                actionType: 'UPDATE',
                action: 'แก้ไขข้อมูลสมาชิก',
                detail: `แก้ไขข้อมูลสมาชิก: ${updatedMember.firstName || ''} ${updatedMember.lastName || ''} (รหัส: ${updatedMember.memberId}) [แก้ไข: ${changedFieldsSummary}]`,
                targetId: updatedMember.memberId || req.params.id,
                targetType: 'Member',
                metadata: {
                    memberId: updatedMember.memberId,
                    memberName: `${updatedMember.firstName || ''} ${updatedMember.lastName || ''}`,
                    changedFields: changes.map(c => c.field)
                },
                changes: {
                    before: changes.reduce((acc, c) => ({ ...acc, [c.label]: c.before }), {}),
                    after: changes.reduce((acc, c) => ({ ...acc, [c.label]: c.after }), {})
                }
            });
        }

        res.json({ success: true, member: updatedMember });
    } catch (err) {
        res.status(400).json({ success: false, message: err.message });
    }
});

// Delete member
app.delete('/api/members/:id', checkAdminRole, async (req, res) => {
    try {
        const deleted = await Member.findByIdAndDelete(req.params.id);
        if (!deleted) return res.status(404).json({ success: false, message: 'ไม่พบข้อมูลสมาชิก' });

        await recordAuditLog(req, {
            module: 'MEMBERS',
            actionType: 'DELETE',
            action: 'ลบข้อมูลสมาชิก',
            detail: `ลบข้อมูลสมาชิก: ${deleted.firstName || ''} ${deleted.lastName || ''} (รหัส: ${deleted.memberId}, เบอร์: ${deleted.phone})`,
            targetId: deleted.memberId || req.params.id,
            targetType: 'Member',
            metadata: { memberId: deleted.memberId, name: `${deleted.firstName || ''} ${deleted.lastName || ''}`, phone: deleted.phone }
        });

        res.json({ success: true, message: 'ลบข้อมูลสมาชิกสำเร็จ' });
    } catch (err) {
        res.status(500).json({ success: false, message: err.message });
    }
});

// Upload ID card image for member
app.post('/api/members/:id/upload-id-card', memberUpload.single('idCardImage'), async (req, res) => {
    try {
        if (!req.file) {
            return res.status(400).json({ success: false, message: 'ไม่พบไฟล์รูปภาพ' });
        }
        const imageUrl = req.file.path;
        const oldMember = await Member.findById(req.params.id);
        if (!oldMember) {
            return res.status(404).json({ success: false, message: 'ไม่พบข้อมูลสมาชิก' });
        }

        let staffName = 'ไม่ระบุ';
        if (req.headers['x-staff-name']) {
            try {
                staffName = decodeURIComponent(req.headers['x-staff-name']);
            } catch (_) {
                staffName = req.headers['x-staff-name'];
            }
        }
        const role = req.headers['x-user-role'] || '-';
        const username = req.headers['x-staff-username'] || '';

        const historyEntry = {
            changedAt: new Date(),
            changedBy: staffName,
            username: username,
            role: role,
            changes: [{
                field: 'idCardImage',
                label: 'รูปถ่ายบัตรประชาชน',
                before: oldMember.idCardImage ? 'รูปเดิม' : 'ไม่มีรูป',
                after: 'อัปโหลดรูปใหม่แล้ว'
            }]
        };

        const updatedMember = await Member.findByIdAndUpdate(
            req.params.id,
            {
                $set: { idCardImage: imageUrl },
                $push: {
                    editHistory: {
                        $each: [historyEntry],
                        $position: 0
                    }
                }
            },
            { new: true }
        );

        await recordAuditLog(req, {
            module: 'MEMBERS',
            actionType: 'UPDATE',
            action: 'อัปโหลดรูปบัตรประชาชน',
            detail: `อัปโหลดรูปบัตรประชาชนสมาชิก: ${updatedMember.firstName || ''} ${updatedMember.lastName || ''} (รหัส: ${updatedMember.memberId})`,
            targetId: updatedMember.memberId || req.params.id,
            targetType: 'Member',
            changes: {
                before: { 'รูปถ่ายบัตรประชาชน': oldMember.idCardImage ? 'มีรูปภาพเดิม' : 'ไม่มีรูป' },
                after: { 'รูปถ่ายบัตรประชาชน': 'อัปโหลดรูปใหม่' }
            }
        });

        res.json({ success: true, idCardImage: imageUrl });
    } catch (err) {
        res.status(500).json({ success: false, message: err.message });
    }
});

// Get member edit history
app.get('/api/members/:id/history', async (req, res) => {
    try {
        let member = null;
        if (mongoose.Types.ObjectId.isValid(req.params.id)) {
            member = await Member.findById(req.params.id).lean();
        }
        if (!member) {
            member = await Member.findOne({ memberId: req.params.id }).lean();
        }
        if (!member) {
            return res.status(404).json({ success: false, message: 'ไม่พบข้อมูลสมาชิก' });
        }

        // 1. Embedded edit history from member record
        const directHistory = Array.isArray(member.editHistory) ? [...member.editHistory] : [];

        // 2. Query any historical AuditLog records for this member
        const auditLogs = await AuditLog.find({
            module: 'MEMBERS',
            targetId: { $in: [member.memberId, String(member._id)] }
        }).sort({ timestamp: -1 }).limit(100).lean();

        // 3. Merge AuditLogs if not already recorded in directHistory
        const unifiedHistory = [...directHistory];

        for (const log of auditLogs) {
            const logTime = new Date(log.timestamp || log.createdAt).getTime();
            const exists = directHistory.some(dh => Math.abs(new Date(dh.changedAt).getTime() - logTime) < 3000);
            if (!exists && log.changes) {
                const changes = [];
                const before = log.changes.before || {};
                const after = log.changes.after || {};
                const allKeys = Array.from(new Set([...Object.keys(before), ...Object.keys(after)]));
                for (const k of allKeys) {
                    changes.push({
                        field: k,
                        label: MEMBER_FIELD_LABEL_MAP[k] || k,
                        before: before[k] ?? '-',
                        after: after[k] ?? '-'
                    });
                }
                if (changes.length > 0 || log.action) {
                    unifiedHistory.push({
                        changedAt: log.timestamp || log.createdAt,
                        changedBy: log.staffName || 'System',
                        username: log.username || '',
                        role: log.role || '-',
                        action: log.action || 'แก้ไขข้อมูลสมาชิก',
                        detail: log.detail || '',
                        changes: changes
                    });
                }
            }
        }

        // Sort descending by changedAt
        unifiedHistory.sort((a, b) => new Date(b.changedAt) - new Date(a.changedAt));

        res.json({
            success: true,
            member: {
                _id: member._id,
                memberId: member.memberId,
                name: `${member.prefix || ''} ${member.firstName} ${member.lastName}`.trim(),
                phone: member.phone,
                citizenId: member.citizenId,
                createdAt: member.createdAt,
                createdBy: member.createdBy || '-'
            },
            history: unifiedHistory
        });
    } catch (err) {
        console.error('Get member history error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// --- Shops API ---

// Get all finance companies
app.get('/api/finance-companies', async (req, res) => {
    try {
        const companies = await FinanceCompany.find().sort({ createdAt: -1 });
        res.json(companies);
    } catch (err) {
        res.status(500).json({ success: false, message: err.message });
    }
});

// Create new finance company
app.post('/api/finance-companies', checkAdminRole, async (req, res) => {
    try {
        const { name } = req.body;
        if (!name) return res.status(400).json({ success: false, message: 'กรุณากรอกชื่อบริษัทไฟแนนซ์' });

        // Generate Unique Company ID: FIN + 6 digits
        let companyId;
        let isUnique = false;
        while (!isUnique) {
            const random = Math.floor(100000 + Math.random() * 900000).toString();
            companyId = 'FIN' + random;
            const existing = await FinanceCompany.findOne({ companyId });
            if (!existing) isUnique = true;
        }

        const newCompany = new FinanceCompany({
            name,
            companyId
        });
        await newCompany.save();
        res.status(201).json({ success: true, company: newCompany });
    } catch (err) {
        res.status(400).json({ success: false, message: err.message });
    }
});

// Update finance company name
app.put('/api/finance-companies/:id', checkAdminRole, async (req, res) => {
    try {
        const { name } = req.body;
        if (!name) return res.status(400).json({ success: false, message: 'กรุณากรอกชื่อบริษัทไฟแนนซ์' });

        const updated = await FinanceCompany.findByIdAndUpdate(
            req.params.id,
            { name },
            { new: true }
        );
        if (!updated) return res.status(404).json({ success: false, message: 'ไม่พบข้อมูลบริษัทไฟแนนซ์' });
        res.json({ success: true, company: updated });
    } catch (err) {
        res.status(400).json({ success: false, message: err.message });
    }
});

// Toggle status of finance company
app.put('/api/finance-companies/:id/status', checkAdminRole, async (req, res) => {
    try {
        const { status } = req.body;
        if (!['active', 'suspended'].includes(status)) {
            return res.status(400).json({ success: false, message: 'สถานะไม่ถูกต้อง' });
        }
        const updated = await FinanceCompany.findByIdAndUpdate(
            req.params.id,
            { status },
            { new: true }
        );
        if (!updated) return res.status(404).json({ success: false, message: 'ไม่พบข้อมูลบริษัทไฟแนนซ์' });
        res.json({ success: true, company: updated });
    } catch (err) {
        res.status(400).json({ success: false, message: err.message });
    }
});

// Get all shops
app.get('/api/shops', async (req, res) => {
    try {
        const shops = await Shop.find().sort({ createdAt: -1 });
        res.json(shops);
    } catch (err) {
        res.status(500).json({ success: false, message: err.message });
    }
});

// Create new shop
app.post('/api/shops', async (req, res) => {
    try {
        // Generate Unique Shop ID: SMP + 6 digits
        let shopId;
        let isUnique = false;
        while (!isUnique) {
            const random = Math.floor(100000 + Math.random() * 900000).toString();
            shopId = 'SMP' + random;
            const existing = await Shop.findOne({ shopId });
            if (!existing) isUnique = true;
        }

        const newShop = new Shop({
            ...req.body,
            shopId
        });
        await newShop.save();
        res.status(201).json({ success: true, shop: newShop });
    } catch (err) {
        res.status(400).json({ success: false, message: err.message });
    }
});

// Update shop
app.put('/api/shops/:id', async (req, res) => {
    try {
        const updatedShop = await Shop.findByIdAndUpdate(
            req.params.id,
            req.body,
            { new: true }
        );
        if (!updatedShop) return res.status(404).json({ success: false, message: 'ไม่พบข้อมูลร้านค้า' });
        res.json({ success: true, shop: updatedShop });
    } catch (err) {
        res.status(400).json({ success: false, message: err.message });
    }
});

// Delete shop
app.delete('/api/shops/:id', async (req, res) => {
    try {
        const deleted = await Shop.findByIdAndDelete(req.params.id);
        if (!deleted) return res.status(404).json({ success: false, message: 'ไม่พบข้อมูลร้านค้า' });
        res.json({ success: true, message: 'ลบข้อมูลร้านค้าสำเร็จ' });
    } catch (err) {
        res.status(500).json({ success: false, message: err.message });
    }
});

// ═══════════════════════════════════════════════════════════════════
// DEPOSIT API ROUTES (การมัดจำ)
// ═══════════════════════════════════════════════════════════════════

// Upload deposit evidence image (dedicated folder)
app.post('/api/upload/deposit', depositUpload.single('file'), (req, res) => {
    try {
        if (!req.file) return res.status(400).json({ message: 'No file uploaded' });
        res.json({ url: req.file.path });
    } catch (e) {
        res.status(500).json({ message: e.message });
    }
});

// Create new deposit
app.post('/api/deposits', async (req, res) => {
    try {
        const { deviceType, deviceModel } = req.body;
        if (deviceType || deviceModel) {
            const catError = await validateProductCatalogFields({ type: deviceType, model: deviceModel });
            if (catError) {
                return res.status(400).json({ success: false, message: catError });
            }
        }

        const deposit = new Deposit(req.body);
        await deposit.save();

        // 🌟 Record in Finance module
        try {
            const tempCash = Number(deposit.cashAmount) || 0;
            const tempTransfer = Number(deposit.transferAmount) || 0;
            const tempPaymentMethod = deposit.paymentMethod || 'โอนเงิน';

            const financeLog = new FinanceTransaction({
                transactionDate: deposit.transactionDate || new Date(),
                policyNumber: '-', // Not available yet
                customerName: `${deposit.customerFirstName || ''} ${deposit.customerLastName || ''}`.trim(),
                actionType: `รับเงินมัดจำ ${deposit.deviceType || ''} ${deposit.deviceModel || ''}`.trim(),
                paymentMethod: tempPaymentMethod,
                cashReceived: tempCash,
                transferAmount: tempTransfer,
                changeAmount: 0,
                netTotal: deposit.depositAmount || 0,
                branch: deposit.shopBranch || null,
                evidenceUrl: deposit.evidenceUrl || '',
                recordedBy: deposit.staffName || 'System'
            });
            await financeLog.save();
        } catch (fErr) {
            console.error('Failed to record FinanceTransaction for deposit:', fErr);
            // We do not fail the deposit creation if finance logging fails
        }

        res.status(201).json({ success: true, deposit });
    } catch (err) {
        res.status(400).json({ success: false, message: err.message });
    }
});

// Get all deposits (newest first)
app.get('/api/deposits', async (req, res) => {
    try {
        // อัปเดตสถานะมัดจำเป็น ยกเลิก อัตโนมัติ หากเลยวันที่สิ้นสุดการมัดจำ (30 วัน นับจากวันที่ซื้อเครื่อง)
        const expiryBoundaryDate = new Date();
        expiryBoundaryDate.setDate(expiryBoundaryDate.getDate() - 30);

        // เรารีเซ็ตเวลาเป็นเริ่มต้นของวัน เพื่อให้ครอบคลุมทั้งวันนั้น (ขึ้นอยู่กับ Requirement ว่านับแบบเป๊ะๆ หรือหมดสิ้นวัน)
        // สำหรับที่นี่ ให้นับ 24ชม x 30 วัน
        await Deposit.updateMany(
            { status: 'Active', deviceDate: { $lt: expiryBoundaryDate } },
            { $set: { status: 'Cancelled' } }
        );

        const deposits = await Deposit.find().sort({ createdAt: -1 });
        res.json(deposits);
    } catch (err) {
        res.status(500).json({ success: false, message: err.message });
    }
});

// Export Deposits to Excel
app.get('/api/deposits/export/excel', checkAdminRole, async (req, res) => {
    try {
        const match = {};
        const { search, status } = req.query;

        if (search) {
            const regex = { $regex: search, $options: 'i' };
            match.$or = [
                { customerFirstName: regex },
                { customerLastName: regex },
                { customerPhone: regex },
                { deviceType: regex },
                { deviceModel: regex },
                { shopBranch: regex },
                { staffName: regex }
            ];
        }

        if (status && status !== 'all') {
            if (status === 'Expired') {
                // If they ask for 'Expired', it technically might be stored as 'Cancelled' or evaluated on the fly
                // But let's support exact backend status matching for simplicity
                match.status = 'Expired';
            } else {
                match.status = status;
            }
        }

        const deposits = await Deposit.find(match).sort({ createdAt: -1 }).lean();

        const workbook = new ExcelJS.Workbook();
        const ws = workbook.addWorksheet('Deposits');

        ws.columns = [
            { header: 'วันที่ทำรายการ', key: 'transactionDate', width: 22 },
            { header: 'ชื่อลูกค้า', key: 'customerFirstName', width: 20 },
            { header: 'นามสกุล', key: 'customerLastName', width: 20 },
            { header: 'เบอร์โทร', key: 'customerPhone', width: 15 },
            { header: 'ประเภทเครื่อง', key: 'deviceType', width: 15 },
            { header: 'รุ่นเครื่อง', key: 'deviceModel', width: 25 },
            { header: 'วันที่สิ้นสุดมัดจำ', key: 'endDate', width: 22 },
            { header: 'จำนวนเงินมัดจำ', key: 'depositAmount', width: 15 },
            { header: 'สาขา', key: 'shopBranch', width: 25 },
            { header: 'สถานะ', key: 'status', width: 15 },
            { header: 'ผู้ทำรายการ', key: 'staffName', width: 20 },
            { header: 'หมายเหตุ', key: 'remark', width: 30 }
        ];

        deposits.forEach(d => {
            let endDateStr = '-';
            let computedStatus = d.status || 'Active';
            if (d.deviceDate) {
                const endDate = new Date(d.deviceDate);
                endDate.setDate(endDate.getDate() + 30);
                endDateStr = endDate.toLocaleDateString('th-TH', { year: 'numeric', month: '2-digit', day: '2-digit' });

                if (computedStatus === 'Active' && new Date() > endDate) {
                    computedStatus = 'Expired';
                }
            }

            // If user filtered by Expired but DB hasn't updated or computed handles it:
            if (status === 'Expired' && computedStatus !== 'Expired') return;

            ws.addRow({
                transactionDate: d.transactionDate ? new Date(d.transactionDate).toLocaleString('th-TH') : '-',
                customerFirstName: d.customerFirstName || '-',
                customerLastName: d.customerLastName || '-',
                customerPhone: d.customerPhone || '-',
                deviceType: d.deviceType || '-',
                deviceModel: d.deviceModel || '-',
                endDate: endDateStr,
                depositAmount: d.depositAmount || 0,
                shopBranch: d.shopBranch || '-',
                status: computedStatus,
                staffName: d.staffName || '-',
                remark: d.remark || '-'
            });
        });

        res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
        res.setHeader('Content-Disposition', 'attachment; filename=Deposits.xlsx');
        await workbook.xlsx.write(res);
        res.end();
    } catch (err) {
        res.status(500).json({ success: false, message: err.message });
    }
});

// Get deposit by ID
app.get('/api/deposits/:id', async (req, res) => {
    try {
        const deposit = await Deposit.findById(req.params.id);
        if (!deposit) return res.status(404).json({ success: false, message: 'Deposit not found' });
        res.json(deposit);
    } catch (err) {
        res.status(500).json({ success: false, message: err.message });
    }
});

// Update deposit status
app.put('/api/deposits/:id/status', async (req, res) => {
    try {
        const { status } = req.body;
        if (!['Active', 'Completed', 'Cancelled'].includes(status)) {
            return res.status(400).json({ success: false, message: 'Invalid status value' });
        }
        const deposit = await Deposit.findByIdAndUpdate(
            req.params.id,
            { status },
            { new: true }
        );
        if (!deposit) return res.status(404).json({ success: false, message: 'Deposit not found' });
        res.json({ success: true, deposit });
    } catch (err) {
        res.status(500).json({ success: false, message: err.message });
    }
});

// Global Error Handler
app.use((err, req, res, next) => {
    console.error('SERVER ERROR:', err);
    if (err instanceof multer.MulterError) {
        return res.status(400).json({ success: false, message: 'Upload Error: ' + err.message });
    }
    res.status(500).json({ success: false, message: 'Server Error: ' + err.message });
});

// ═══════════════════════════════════════════════════════════════════
// APPROVER EDIT WARRANTY
// ═══════════════════════════════════════════════════════════════════
app.put('/api/warranties/:id/approver-edit', async (req, res) => {
    try {
        const warrantyId = req.params.id;
        const { device, customer, package, staffName } = req.body;

        const w = await Warranty.findById(warrantyId);
        if (!w) return res.status(404).json({ message: 'Warranty not found' });

        // Build log details
        let changes = [];
        const safeDateStr = (d) => {
            if (!d) return '';
            const dt = new Date(d);
            return isNaN(dt.getTime()) ? '' : dt.toISOString().split('T')[0];
        };

        if (customer) {
            const customerFields = ['citizenId', 'prefix', 'firstName', 'lastName', 'firstNameEn', 'lastNameEn', 'gender', 'phone', 'birthdate', 'expiryDate', 'postalCode', 'idCardAddress', 'shippingAddress'];
            customerFields.forEach(f => {
                if (customer[f] !== undefined && customer[f] !== null) {
                    let oldVal = w.customer && w.customer[f] !== undefined && w.customer[f] !== null ? w.customer[f] : '';
                    let newVal = customer[f] !== undefined && customer[f] !== null ? customer[f] : '';

                    if (f === 'birthdate' || f === 'expiryDate') {
                        oldVal = safeDateStr(oldVal);
                        newVal = safeDateStr(newVal);
                    } else {
                        oldVal = String(oldVal).trim();
                        newVal = String(newVal).trim();
                    }

                    if (oldVal !== newVal) {
                        changes.push(`${f}: จาก "${oldVal}" เป็น "${newVal}"`);
                    }
                }
            });
        }

        if (device) {
            const deviceFields = ['type', 'model', 'color', 'capacity', 'serial', 'imei', 'officialWarrantyEnd', 'deviceValue'];
            deviceFields.forEach(f => {
                if (device[f] !== undefined && device[f] !== null) {
                    let oldVal = w.device && w.device[f] !== undefined && w.device[f] !== null ? w.device[f] : '';
                    let newVal = device[f] !== undefined && device[f] !== null ? device[f] : '';

                    if (f === 'officialWarrantyEnd') {
                        oldVal = safeDateStr(oldVal);
                        newVal = safeDateStr(newVal);
                    } else {
                        oldVal = String(oldVal).trim();
                        newVal = String(newVal).trim();
                    }

                    if (oldVal !== newVal) {
                        changes.push(`${f}: จาก "${oldVal}" เป็น "${newVal}"`);
                    }
                }
            });
        }

        // Validate duplicates and catalog for device
        if (device) {
            const catError = await validateProductCatalogFields(device);
            if (catError) return res.status(400).json({ success: false, message: catError });

            if (device.serial) {
                const existingSerial = await Warranty.findOne({ _id: { $ne: warrantyId }, 'device.serial': device.serial, approvalStatus: { $ne: 'rejected' } });
                if (existingSerial) return res.status(400).json({ message: 'Serial นี้ถูกลงทะเบียนแล้วและไม่ได้อยู่ในสถานะไม่อนุมัติ' });
            }
            if (device.imei) {
                const existingImei = await Warranty.findOne({ _id: { $ne: warrantyId }, 'device.imei': device.imei, approvalStatus: { $ne: 'rejected' } });
                if (existingImei) return res.status(400).json({ message: 'IMEI นี้ถูกลงทะเบียนแล้วและไม่ได้อยู่ในสถานะไม่อนุมัติ' });
            }
        }

        // Update Warranty Model (Device)
        if (device) w.device = { ...w.device, ...device };

        // Update Warranty Model (Customer)
        if (customer) w.customer = { ...w.customer, ...customer };

        await w.save();

        if (customer) {
            const customerFullName = `${w.customer?.firstName || ''} ${w.customer?.lastName || ''}`.trim();
            if (customerFullName) {
                await FinanceTransaction.updateMany(
                    { policyNumber: w.policyNumber },
                    { $set: { customerName: customerFullName } }
                );
            }
            // Also update Member schema to sync changes permanently
            const member = await Member.findOne({ memberId: w.memberId });
            if (member) {
                const mflds = ['firstName', 'lastName', 'phone', 'citizenId', 'age', 'prefix', 'firstNameEn', 'lastNameEn', 'gender', 'birthdate', 'expiryDate', 'postalCode', 'idCardAddress', 'shippingAddress'];
                mflds.forEach(f => {
                    if (customer[f] !== undefined && customer[f] !== null) {
                        member[f] = customer[f];
                    }
                });
                await member.save();
            }
        }

        let logDetailStr = `แก้ไขข้อมูลสัญญา ${w.policyNumber} (ก่อนอนุมัติ)`;
        if (changes.length > 0) {
            logDetailStr += ` | รายละเอียด: ${changes.join(', ')}`;
        }
        await logAction('Approver Edit Warranty', logDetailStr, staffName || 'Approver');
        res.json({ success: true, message: 'Updated successfully' });
    } catch (err) {
        console.error('Approver Edit Error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// ═══════════════════════════════════════════════════════════════════
// GET /api/members-list — รายชื่อสมาชิกทั้งหมด พร้อมจำนวนแพ็กเกจ (รองรับตัวกรอง startDate, endDate, shop)
// ═══════════════════════════════════════════════════════════════════
app.get('/api/members-list', async (req, res) => {
    try {
        const { startDate, endDate, shop } = req.query || {};

        // 1) ดึงสมาชิกตามตัวกรอง (สอดคล้องกับ KPI จำนวนสมาชิกในแดชบอร์ดผู้บริหาร)
        const memberMatch = await buildExecutiveMemberMatch({ startDate, endDate, shop });
        const members = await Member.find(memberMatch).sort({ createdAt: -1 }).lean();

        // 2) นับจำนวน warranty (package) ต่อ memberId
        const pkgMatch = { approvalStatus: { $nin: ['rejected'] } };
        if (shop) {
            pkgMatch.shopName = String(shop);
        }
        const packageCounts = await Warranty.aggregate([
            { $match: pkgMatch },
            { $group: { _id: '$memberId', count: { $sum: 1 } } }
        ]);
        const countMap = {};
        packageCounts.forEach(p => { countMap[p._id] = p.count; });

        // 3) รวมข้อมูล
        const result = members.map(m => ({
            memberId: m.memberId || '-',
            name: `${m.prefix || ''}${m.firstName || ''} ${m.lastName || ''}`.trim(),
            phone: m.phone || '-',
            registeredAt: m.createdAt || null,
            packageCount: countMap[m.memberId] || 0
        }));

        res.json({ success: true, members: result });
    } catch (err) {
        console.error('GET /api/members-list error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// ═══════════════════════════════════════════════════════════════════
// MANUAL EXPENSE ROUTES (รายจ่ายบันทึกเอง)
// ═══════════════════════════════════════════════════════════════════

app.post('/api/manual-expenses', manualExpenseUpload.single('receipt'), async (req, res) => {
    try {
        const { expenseDate, category, title, amount, note, recordedBy } = req.body;

        if (!expenseDate || !category || !title || !amount || !recordedBy) {
            return res.status(400).json({ success: false, message: 'กรุณากรอกข้อมูลที่จำเป็นให้ครบถ้วน' });
        }

        const data = {
            expenseDate: new Date(expenseDate),
            category,
            title,
            amount: Number(amount),
            note: note || '',
            recordedBy,
            receiptUrl: req.file ? req.file.path : ''
        };

        const doc = await new ManualExpense(data).save();

        await logAction('CREATE_MANUAL_EXPENSE', `บันทึกรายจ่าย "${title}" จำนวน ${amount} บาท`, recordedBy);

        res.json({ success: true, data: doc });
    } catch (err) {
        console.error('POST /api/manual-expenses error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

app.get('/api/manual-expenses', async (req, res) => {
    try {
        const query = {};
        if (req.query.startDate) {
            query.expenseDate = { ...(query.expenseDate || {}), $gte: new Date(String(req.query.startDate)) };
        }
        if (req.query.endDate) {
            query.expenseDate = { ...(query.expenseDate || {}), $lte: new Date(String(req.query.endDate) + 'T23:59:59.999Z') };
        }
        if (req.query.search) {
            const regex = { $regex: String(req.query.search), $options: 'i' };
            query.$or = [
                { title: regex },
                { category: regex },
                { note: regex },
                { recordedBy: regex }
            ];
        }
        const data = await ManualExpense.find(query).sort({ expenseDate: -1 }).lean();
        res.json({ success: true, data });
    } catch (err) {
        console.error('GET /api/manual-expenses error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

app.put('/api/manual-expenses/:id', manualExpenseUpload.single('receipt'), async (req, res) => {
    try {
        const { expenseDate, category, title, amount, note, staffName } = req.body;
        const doc = await ManualExpense.findById(req.params.id);
        if (!doc) return res.status(404).json({ success: false, message: 'ไม่พบรายการ' });

        if (expenseDate) doc.expenseDate = new Date(expenseDate);
        if (category) doc.category = category;
        if (title) doc.title = title;
        if (amount !== undefined) doc.amount = Number(amount);
        if (note !== undefined) doc.note = note;
        if (req.file) doc.receiptUrl = req.file.path;

        await doc.save();
        await logAction('UPDATE_MANUAL_EXPENSE', `แก้ไขรายจ่าย "${doc.title}" จำนวน ${doc.amount} บาท`, staffName || req.body.recordedBy || 'System');
        res.json({ success: true, data: doc });
    } catch (err) {
        console.error('PUT /api/manual-expenses/:id error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

app.delete('/api/manual-expenses/:id', async (req, res) => {
    try {
        const doc = await ManualExpense.findByIdAndDelete(req.params.id);
        if (!doc) return res.status(404).json({ success: false, message: 'ไม่พบรายการ' });
        const staff = req.query.staffName || (req.body && req.body.staffName) || 'System';
        await logAction('DELETE_MANUAL_EXPENSE', `ลบรายจ่าย "${doc.title}" จำนวน ${doc.amount} บาท`, staff);
        res.json({ success: true });
    } catch (err) {
        console.error('DELETE /api/manual-expenses/:id error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// ═══════════════════════════════════════════════════════════════════
// ADMIN EXPENSE ROUTES (รายจ่ายบริหาร)
// ═══════════════════════════════════════════════════════════════════

// GET /api/expense-categories — ดึงหมวดหมู่ทั้งหมด (seed ถ้าว่าง)
app.get('/api/expense-categories', async (req, res) => {
    try {
        let categories = await ExpenseCategory.find().sort({ name: 1 }).lean();
        if (categories.length === 0) {
            const defaults = [
                'ค่าใช้จ่ายอุปกรณ์',
                'ค่าขนส่ง',
                'ค่าคอมมิสชั่นพนักงาน',
                'ค่ายิงแอ็ด',
                'เงินเดือนพนักงาน',
                'ค่าใช้จ่ายอื่นๆ'
            ];
            await ExpenseCategory.insertMany(defaults.map(name => ({ name })));
            categories = await ExpenseCategory.find().sort({ name: 1 }).lean();
        }
        res.json({ success: true, data: categories });
    } catch (err) {
        console.error('GET /api/expense-categories error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// POST /api/admin-expenses — บันทึกรายจ่ายบริหาร (สร้างหมวดหมู่ใหม่อัตโนมัติ)
app.post('/api/admin-expenses', async (req, res) => {
    try {
        const { expenseDate, category, title, amount, recordedBy } = req.body;

        if (!expenseDate || !category || !title || !amount || !recordedBy) {
            return res.status(400).json({ success: false, message: 'กรุณากรอกข้อมูลที่จำเป็นให้ครบถ้วน' });
        }

        // Auto-create new category if it doesn't exist
        const existingCat = await ExpenseCategory.findOne({ name: category });
        if (!existingCat) {
            await new ExpenseCategory({ name: category }).save();
        }

        const doc = await new AdminExpense({
            expenseDate: new Date(expenseDate),
            category,
            title,
            amount: Number(amount),
            recordedBy
        }).save();

        await logAction('CREATE_ADMIN_EXPENSE', `บันทึกรายจ่ายบริหาร "${title}" หมวด "${category}" จำนวน ${amount} บาท`, recordedBy);

        res.json({ success: true, data: doc });
    } catch (err) {
        console.error('POST /api/admin-expenses error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// GET /api/admin-expenses — ดึงรายจ่ายบริหารทั้งหมด
app.get('/api/admin-expenses', async (req, res) => {
    try {
        const query = {};
        if (req.query.startDate) {
            query.expenseDate = { ...(query.expenseDate || {}), $gte: new Date(String(req.query.startDate)) };
        }
        if (req.query.endDate) {
            query.expenseDate = { ...(query.expenseDate || {}), $lte: new Date(String(req.query.endDate) + 'T23:59:59.999Z') };
        }
        if (req.query.search) {
            const regex = { $regex: String(req.query.search), $options: 'i' };
            query.$or = [
                { title: regex },
                { category: regex },
                { recordedBy: regex }
            ];
        }
        const data = await AdminExpense.find(query).sort({ expenseDate: -1 }).lean();
        const totalAmount = data.reduce((sum, d) => sum + (d.amount || 0), 0);
        res.json({ success: true, data, totalAmount });
    } catch (err) {
        console.error('GET /api/admin-expenses error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// PUT /api/admin-expenses/:id — แก้ไขรายจ่ายบริหาร
app.put('/api/admin-expenses/:id', async (req, res) => {
    try {
        const { expenseDate, category, title, amount, staffName } = req.body;
        const doc = await AdminExpense.findById(req.params.id);
        if (!doc) return res.status(404).json({ success: false, message: 'ไม่พบรายการรายจ่ายบริหาร' });

        if (category) {
            const existingCat = await ExpenseCategory.findOne({ name: category });
            if (!existingCat) {
                await new ExpenseCategory({ name: category }).save();
            }
            doc.category = category;
        }

        if (expenseDate) doc.expenseDate = new Date(expenseDate);
        if (title) doc.title = title;
        if (amount !== undefined) doc.amount = Number(amount);

        await doc.save();
        await logAction('UPDATE_ADMIN_EXPENSE', `แก้ไขรายจ่ายบริหาร "${doc.title}" หมวด "${doc.category}" จำนวน ${doc.amount} บาท`, staffName || req.body.recordedBy || 'System');
        res.json({ success: true, data: doc });
    } catch (err) {
        console.error('PUT /api/admin-expenses/:id error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// DELETE /api/admin-expenses/:id — ลบรายจ่ายบริหาร
app.delete('/api/admin-expenses/:id', async (req, res) => {
    try {
        const doc = await AdminExpense.findByIdAndDelete(req.params.id);
        if (!doc) return res.status(404).json({ success: false, message: 'ไม่พบรายการรายจ่ายบริหาร' });
        const staff = req.query.staffName || (req.body && req.body.staffName) || 'System';
        await logAction('DELETE_ADMIN_EXPENSE', `ลบรายจ่ายบริหาร "${doc.title}" หมวด "${doc.category}" จำนวน ${doc.amount} บาท`, staff);
        res.json({ success: true });
    } catch (err) {
        console.error('DELETE /api/admin-expenses/:id error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// ═══════════════════════════════════════════════════════════════════
// PRODUCT CATALOG MANAGEMENT APIs (Types, Models, Colors, Capacities)
// ═══════════════════════════════════════════════════════════════════

// ฟังก์ชัน Auto-Seed ข้อมูลเริ่มต้นเข้าฐานข้อมูล หากยังไม่มีข้อมูล
async function seedDefaultProductCatalog() {
    try {
        const count = await ProductCatalog.countDocuments();
        if (count > 0) return;

        console.log('🌱 Seeding initial Product Catalog data...');
        const initialItems = [
            // Types (ประเภทสินค้า)
            { category: 'type', name: 'iPhone', sortOrder: 1 },
            { category: 'type', name: 'iPad', sortOrder: 2 },

            // Models - iPhone (รุ่นสินค้า iPhone)
            { category: 'model', name: 'iPhone 13', parentType: 'iPhone', sortOrder: 1 },
            { category: 'model', name: 'iPhone 13 Pro', parentType: 'iPhone', sortOrder: 2 },
            { category: 'model', name: 'iPhone 13 Pro Max', parentType: 'iPhone', sortOrder: 3 },
            { category: 'model', name: 'iPhone 14', parentType: 'iPhone', sortOrder: 4 },
            { category: 'model', name: 'iPhone 14 Plus', parentType: 'iPhone', sortOrder: 5 },
            { category: 'model', name: 'iPhone 14 Pro', parentType: 'iPhone', sortOrder: 6 },
            { category: 'model', name: 'iPhone 14 Pro Max', parentType: 'iPhone', sortOrder: 7 },
            { category: 'model', name: 'iPhone 15', parentType: 'iPhone', sortOrder: 8 },
            { category: 'model', name: 'iPhone 15 Plus', parentType: 'iPhone', sortOrder: 9 },
            { category: 'model', name: 'iPhone 15 Pro', parentType: 'iPhone', sortOrder: 10 },
            { category: 'model', name: 'iPhone 15 Pro Max', parentType: 'iPhone', sortOrder: 11 },
            { category: 'model', name: 'iPhone 16', parentType: 'iPhone', sortOrder: 12 },
            { category: 'model', name: 'iPhone 16 Plus', parentType: 'iPhone', sortOrder: 13 },
            { category: 'model', name: 'iPhone 16 Pro', parentType: 'iPhone', sortOrder: 14 },
            { category: 'model', name: 'iPhone 16 Pro Max', parentType: 'iPhone', sortOrder: 15 },
            { category: 'model', name: 'iPhone 17', parentType: 'iPhone', sortOrder: 16 },
            { category: 'model', name: 'iPhone 17 Pro', parentType: 'iPhone', sortOrder: 17 },
            { category: 'model', name: 'iPhone 17 Pro Max', parentType: 'iPhone', sortOrder: 18 },

            // Models - iPad (รุ่นสินค้า iPad)
            { category: 'model', name: 'iPad Gen11', parentType: 'iPad', sortOrder: 1 },
            { category: 'model', name: 'iPad Air7', parentType: 'iPad', sortOrder: 2 },
            { category: 'model', name: 'iPad Air8', parentType: 'iPad', sortOrder: 3 },

            // Colors (สีสินค้า)
            { category: 'color', name: 'สีดำ (Black)', colorCode: '#1c1c1e', sortOrder: 1 },
            { category: 'color', name: 'สีขาว (White)', colorCode: '#f2f2f7', sortOrder: 2 },
            { category: 'color', name: 'บลู (Blue)', colorCode: '#007aff', sortOrder: 3 },
            { category: 'color', name: 'ชมพู (Pink)', colorCode: '#ff2d55', sortOrder: 4 },
            { category: 'color', name: 'เขียว (Green)', colorCode: '#34c759', sortOrder: 5 },
            { category: 'color', name: 'ม่วง (Purple)', colorCode: '#af52de', sortOrder: 6 },
            { category: 'color', name: 'ส้ม (Orange)', colorCode: '#ff9500', sortOrder: 7 },
            { category: 'color', name: 'เหลือง (Yellow)', colorCode: '#ffcc00', sortOrder: 8 },
            { category: 'color', name: 'เงิน (Silver)', colorCode: '#e5e5ea', sortOrder: 9 },
            { category: 'color', name: 'เทา (Gray)', colorCode: '#8e8e93', sortOrder: 10 },
            { category: 'color', name: 'กราไฟต์ (Graphite)', colorCode: '#3a3a3c', sortOrder: 11 },
            { category: 'color', name: 'ทะเลทราย (Desert)', colorCode: '#c4a482', sortOrder: 12 },
            { category: 'color', name: 'ไทเทเนียมทะเลทราย (Desert Titanium)', colorCode: '#be9b7b', sortOrder: 13 },
            { category: 'color', name: 'ไวท์ไทเทเนียม (White Titanium)', colorCode: '#e5e4e2', sortOrder: 14 },

            // Capacities (ความจุสินค้า)
            { category: 'capacity', name: '64GB', sortOrder: 1 },
            { category: 'capacity', name: '128GB', sortOrder: 2 },
            { category: 'capacity', name: '256GB', sortOrder: 3 },
            { category: 'capacity', name: '512GB', sortOrder: 4 },
            { category: 'capacity', name: '1TB', sortOrder: 5 },
            { category: 'capacity', name: '2TB', sortOrder: 6 }
        ];

        await ProductCatalog.insertMany(initialItems);
        console.log(`✅ Seeded ${initialItems.length} initial Product Catalog items successfully`);
    } catch (err) {
        console.error('Failed to seed Product Catalog:', err);
    }
}

// GET /api/products-catalog - ดึงข้อมูลสินค้าทั้งหมดหรือกรองตามหมวด
app.get('/api/products-catalog', async (req, res) => {
    try {
        const { category, parentType, search, status } = req.query;
        const filter = {};

        if (status) {
            filter.status = status;
        } else {
            filter.status = 'active';
        }

        if (category) filter.category = category;
        if (parentType) filter.parentType = parentType;
        if (search) {
            filter.name = { $regex: String(search), $options: 'i' };
        }

        const items = await ProductCatalog.find(filter).sort({ sortOrder: 1, createdAt: 1 }).lean();

        // If specific category requested
        if (category) {
            return res.json({ success: true, items });
        }

        // Return all grouped
        const allItems = await ProductCatalog.find({}).sort({ sortOrder: 1, createdAt: 1 }).lean();
        const types = allItems.filter(i => i.category === 'type');
        const models = allItems.filter(i => i.category === 'model');
        const colors = allItems.filter(i => i.category === 'color');
        const capacities = allItems.filter(i => i.category === 'capacity');

        res.json({
            success: true,
            types,
            models,
            colors,
            capacities,
            items: allItems
        });
    } catch (err) {
        console.error('GET /api/products-catalog error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// POST /api/products-catalog - เพิ่มรายการสินค้าใหม่
app.post('/api/products-catalog', async (req, res) => {
    try {
        const { category, name, parentType, colorCode, sortOrder, status, recordedBy } = req.body;
        if (!category || !name) {
            return res.status(400).json({ success: false, message: 'กรุณาระบุหมวดหมู่และชื่อรายการ' });
        }

        const cleanName = String(name).trim();
        const cleanParent = parentType ? String(parentType).trim() : '';

        // Check duplicate
        const existing = await ProductCatalog.findOne({
            category,
            name: cleanName,
            parentType: cleanParent
        });
        if (existing) {
            return res.status(400).json({ success: false, message: `มีรายการ "${cleanName}" ในระบบแล้ว` });
        }

        const newItem = new ProductCatalog({
            category,
            name: cleanName,
            parentType: cleanParent,
            colorCode: colorCode ? String(colorCode).trim() : '',
            sortOrder: Number(sortOrder) || 0,
            status: status || 'active'
        });

        await newItem.save();
        await logAction('เพิ่มข้อมูลสินค้า', `${category}: ${cleanName}`, recordedBy || 'Admin');
        res.json({ success: true, item: newItem, message: 'บันทึกข้อมูลเรียบร้อยแล้ว' });
    } catch (err) {
        console.error('POST /api/products-catalog error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// PUT /api/products-catalog/:id - แก้ไขรายการสินค้า
app.put('/api/products-catalog/:id', async (req, res) => {
    try {
        const { name, parentType, colorCode, sortOrder, status, recordedBy } = req.body;
        const item = await ProductCatalog.findById(req.params.id);
        if (!item) return res.status(404).json({ success: false, message: 'ไม่พบข้อมูลรายการสินค้า' });

        const oldName = item.name;
        if (name) item.name = String(name).trim();
        if (parentType !== undefined) item.parentType = String(parentType).trim();
        if (colorCode !== undefined) item.colorCode = String(colorCode).trim();
        if (sortOrder !== undefined) item.sortOrder = Number(sortOrder);
        if (status) item.status = status;

        await item.save();

        // If a Product Type was renamed, cascade update child models parentType
        if (item.category === 'type' && name && oldName !== item.name) {
            await ProductCatalog.updateMany({ category: 'model', parentType: oldName }, { parentType: item.name });
        }

        await logAction('แก้ไขข้อมูลสินค้า', `${item.category}: ${item.name}`, recordedBy || 'Admin');
        res.json({ success: true, item, message: 'อัปเดตข้อมูลเรียบร้อยแล้ว' });
    } catch (err) {
        console.error('PUT /api/products-catalog/:id error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// DELETE /api/products-catalog/:id - ลบรายการสินค้า
app.delete('/api/products-catalog/:id', async (req, res) => {
    try {
        const item = await ProductCatalog.findByIdAndDelete(req.params.id);
        if (!item) return res.status(404).json({ success: false, message: 'ไม่พบข้อมูลรายการสินค้า' });

        // If deleting a Product Type, also delete its child models
        if (item.category === 'type') {
            await ProductCatalog.deleteMany({ category: 'model', parentType: item.name });
        }

        await logAction('ลบข้อมูลสินค้า', `${item.category}: ${item.name}`, req.query.recordedBy || 'Admin');
        res.json({ success: true, message: 'ลบข้อมูลเรียบร้อยแล้ว' });
    } catch (err) {
        console.error('DELETE /api/products-catalog/:id error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// ═══════════════════════════════════════════════════════════════════
// LINE MESSAGING API & WEBHOOK
// ═══════════════════════════════════════════════════════════════════

// Endpoint สำหรับให้ LINE Webhook ยิงเข้ามาจับ Group ID และตอบกลับอัตโนมัติ
app.post('/api/line/webhook', async (req, res) => {
    try {
        const events = req.body?.events || [];
        for (const event of events) {
            const source = event.source || {};
            const groupId = source.groupId || source.roomId;
            const replyToken = event.replyToken;

            if (groupId) {
                console.log(`\n🔔 [LINE Webhook] ตรวจพบ Group ID: ${groupId}`);
                console.log(`👉 นำค่านี้ไปใส่ใน .env: LINE_GROUP_ID="${groupId}"\n`);
            }

            // ตรวจสอบสถานะการแจ้งเตือนจาก DB เสมอ เพื่อให้ซิงค์ตรงกันทันทีแม้ทำงานหลาย Server (Cloud/Local)
            let isEnabled = getLineNotificationsEnabled();
            try {
                const setting = await SystemSetting.findOne({ key: 'line_notifications_enabled' });
                if (setting && setting.value !== undefined) {
                    isEnabled = !!setting.value;
                    setLineNotificationsEnabled(isEnabled);
                }
            } catch (dbErr) {
                console.error('Error fetching line_notifications_enabled in webhook:', dbErr);
            }

            // ตรวจสอบว่าเปิดการแจ้งเตือน LINE อยู่หรือไม่ ถ้าปิดอยู่ ข้ามการตอบกลับอัตโนมัติทั้งหมด (รวมถึงการพิมพ์ id, สวัสดี, join)
            if (!isEnabled) {
                console.log(`⏸️ [LINE Webhook] ได้รับ Event จาก LINE แต่ไม่ตอบกลับข้อความใดๆ เนื่องจากปิดการแจ้งเตือน LINE อยู่`);
                continue;
            }

            // ถ้ามีการพิมพ์ข้อความ หรือ บอทเพิ่งถูกเชิญเข้ากลุ่ม (join)
            if (event.type === 'join' || (event.type === 'message' && event.message?.type === 'text')) {
                const text = event.message?.text || '';
                if (event.type === 'join' || text.includes('สวัสดี') || text.toLowerCase().includes('groupid') || text.toLowerCase().includes('id')) {
                    const token = process.env.LINE_CHANNEL_ACCESS_TOKEN;
                    if (token && replyToken) {
                        try {
                            await fetch('https://api.line.me/v2/bot/message/reply', {
                                method: 'POST',
                                headers: {
                                    'Content-Type': 'application/json',
                                    'Authorization': `Bearer ${token}`
                                },
                                body: JSON.stringify({
                                    replyToken,
                                    messages: [{
                                        type: 'text',
                                        text: `สวัสดีฉันคือบอทแจ้งเตือนอัตโนมัติ\n(Group ID: ${groupId || 'Direct Message'})`
                                    }]
                                })
                            });
                        } catch (replyErr) {
                            console.error('LINE Reply error:', replyErr);
                        }
                    }
                }
            }
        }
        res.status(200).send('OK');
    } catch (err) {
        console.error('LINE Webhook Error:', err);
        res.status(500).send('Error');
    }
});

// Endpoint สำหรับทดสอบส่งข้อความเข้ากลุ่ม LINE
app.post('/api/line/test-send', async (req, res) => {
    try {
        if (!getLineNotificationsEnabled()) {
            return res.status(400).json({
                success: false,
                message: 'ไม่สามารถส่งข้อความได้เนื่องจากสถานะแจ้งเตือน LINE ถูกปิดอยู่'
            });
        }
        const { message, groupId } = req.body || {};
        const textToSend = message || 'สวัสดีฉันคือบอทแจ้งเตือนอัตโนมัติ';
        const result = await sendLineMessage(textToSend, groupId);
        res.json({ success: true, message: 'ส่งข้อความสำเร็จ', result });
    } catch (err) {
        res.status(500).json({ success: false, message: err.message });
    }
});

// Endpoint สำหรับทดสอบส่งการแจ้งเตือนสัญญารออนุมัติเข้ากลุ่ม LINE
app.post('/api/line/test-warranty-notify', async (req, res) => {
    try {
        if (!getLineNotificationsEnabled()) {
            return res.status(400).json({
                success: false,
                message: 'ไม่สามารถส่งการแจ้งเตือนได้เนื่องจากสถานะแจ้งเตือน LINE ถูกปิดอยู่'
            });
        }
        const { warrantyId, isResubmit } = req.body || {};
        let warranty;
        if (warrantyId) {
            warranty = await Warranty.findById(warrantyId);
        } else {
            warranty = await Warranty.findOne({ approvalStatus: 'pending' }) || await Warranty.findOne();
        }
        if (!warranty) return res.status(404).json({ success: false, message: 'ไม่พบข้อมูลสัญญาสำหรับทดสอบ' });

        const result = await notifyWarrantyPending(warranty, { isResubmit: !!isResubmit });
        res.json({ success: true, message: 'ส่งการแจ้งเตือนสัญญารออนุมัติสำเร็จ', result, policyNumber: warranty.policyNumber });
    } catch (err) {
        res.status(500).json({ success: false, message: err.message });
    }
});
// Endpoint สำหรับอ่านสถานะการเปิด/ปิด การแจ้งเตือน LINE
app.get('/api/line/status', (req, res) => {
    res.json({
        success: true,
        enabled: getLineNotificationsEnabled()
    });
});

// Endpoint สำหรับเปิด/ปิด การแจ้งเตือน LINE
app.post('/api/line/toggle', async (req, res) => {
    try {
        const { enabled, updatedBy } = req.body || {};
        const newStatus = (enabled !== undefined && enabled !== null) ? !!enabled : !getLineNotificationsEnabled();

        await SystemSetting.findOneAndUpdate(
            { key: 'line_notifications_enabled' },
            {
                key: 'line_notifications_enabled',
                value: newStatus,
                updatedBy: updatedBy || req.headers['x-user-name'] || 'Admin',
                updatedAt: new Date()
            },
            { upsert: true, new: true }
        );

        setLineNotificationsEnabled(newStatus);

        if (io) {
            io.emit('line_notify_status_changed', { enabled: newStatus, updatedBy });
        }

        res.json({ success: true, enabled: newStatus });
    } catch (err) {
        res.status(500).json({ success: false, message: err.message });
    }
});

// ═══════════════════════════════════════════════════════════════════
// DYNAMIC MENU PERMISSIONS API
// ═══════════════════════════════════════════════════════════════════

// 1. ดึงข้อมูลการตั้งค่าสิทธิ์เมนูทั้งหมด
app.get('/api/system/menu-permissions', async (req, res) => {
    try {
        const setting = await SystemSetting.findOne({ key: 'menu_permissions' }).lean();
        if (setting && Array.isArray(setting.value) && setting.value.length > 0) {
            // Merge with defaults if any new menus are added
            const savedList = setting.value;
            const existingIds = new Set(savedList.map(item => item.id));
            let merged = [...savedList];
            let hasNewDefaults = false;
            DEFAULT_SYSTEM_MENU_PERMISSIONS.forEach(def => {
                if (!existingIds.has(def.id)) {
                    merged.push(def);
                    hasNewDefaults = true;
                }
            });
            // Sort by order
            merged.sort((a, b) => (Number(a.order) || 99) - (Number(b.order) || 99));

            // If any new default menus were merged, persist to database
            if (hasNewDefaults) {
                await SystemSetting.findOneAndUpdate(
                    { key: 'menu_permissions' },
                    { $set: { value: merged } }
                );
            }

            return res.json({ success: true, data: merged });
        }

        // Initialize with default permissions
        await SystemSetting.findOneAndUpdate(
            { key: 'menu_permissions' },
            {
                key: 'menu_permissions',
                value: DEFAULT_SYSTEM_MENU_PERMISSIONS,
                updatedBy: 'System',
                updatedAt: new Date()
            },
            { upsert: true, new: true }
        );

        res.json({ success: true, data: DEFAULT_SYSTEM_MENU_PERMISSIONS });
    } catch (err) {
        console.error('GET /api/system/menu-permissions error:', err);
        res.status(500).json({ success: false, message: err.message, data: DEFAULT_SYSTEM_MENU_PERMISSIONS });
    }
});

// 2. บันทึกการตั้งค่าสิทธิ์เมนูใหม่ (เฉพาะ Admin)
app.post('/api/system/menu-permissions', checkAdminRole, async (req, res) => {
    try {
        const { menus } = req.body || {};
        if (!Array.isArray(menus) || menus.length === 0) {
            return res.status(400).json({ success: false, message: 'ข้อมูลรายการเมนูไม่ถูกต้อง' });
        }

        // Validate and ensure admin always has access to nav-permissions to prevent lock-out
        const sanitizedMenus = menus.map((m, index) => {
            let roles = Array.isArray(m.roles) ? [...m.roles] : [];
            if (m.id === 'nav-permissions' && !roles.includes('admin')) {
                roles.push('admin');
            }
            return {
                id: String(m.id || '').trim(),
                name: String(m.name || '').trim(),
                category: String(m.category || 'operations').trim(),
                roles: Array.from(new Set(roles)),
                enabled: m.enabled !== false,
                order: typeof m.order === 'number' ? m.order : (index + 1)
            };
        });

        let staffName = req.body && req.body.updatedBy ? req.body.updatedBy : null;
        if (!staffName && req.headers['x-user-name']) {
            try {
                staffName = decodeURIComponent(req.headers['x-user-name']);
            } catch (e) {
                staffName = req.headers['x-user-name'];
            }
        }
        if (!staffName) staffName = 'Admin';

        await SystemSetting.findOneAndUpdate(
            { key: 'menu_permissions' },
            {
                key: 'menu_permissions',
                value: sanitizedMenus,
                updatedBy: staffName,
                updatedAt: new Date()
            },
            { upsert: true, new: true }
        );

        // Record Audit Log
        try {
            await AuditLog.create({
                action: 'UPDATE_MENU_PERMISSIONS',
                detail: `อัปเดตสิทธิ์การมองเห็นและตำแหน่งของเมนู ${sanitizedMenus.length} รายการ`,
                staffName: staffName
            });
        } catch (logErr) {
            console.error('AuditLog error for menu permissions:', logErr.message);
        }

        if (io) {
            io.emit('menu_permissions_updated', sanitizedMenus);
        }

        res.json({
            success: true,
            message: 'บันทึกการตั้งค่าสิทธิ์เมนูเรียบร้อยแล้ว',
            data: sanitizedMenus
        });
    } catch (err) {
        console.error('POST /api/system/menu-permissions error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// 3. รีเซ็ตสิทธิ์เมนูเป็นค่าเริ่มต้น (เฉพาะ Admin)
app.post('/api/system/menu-permissions/reset', checkAdminRole, async (req, res) => {
    try {
        let staffName = req.body && req.body.updatedBy ? req.body.updatedBy : null;
        if (!staffName && req.headers['x-user-name']) {
            try {
                staffName = decodeURIComponent(req.headers['x-user-name']);
            } catch (e) {
                staffName = req.headers['x-user-name'];
            }
        }
        if (!staffName) staffName = 'Admin';

        await SystemSetting.findOneAndUpdate(
            { key: 'menu_permissions' },
            {
                key: 'menu_permissions',
                value: DEFAULT_SYSTEM_MENU_PERMISSIONS,
                updatedBy: staffName,
                updatedAt: new Date()
            },
            { upsert: true, new: true }
        );

        try {
            await AuditLog.create({
                action: 'RESET_MENU_PERMISSIONS',
                detail: 'รีเซ็ตสิทธิ์การมองเห็นเมนูทั้งหมดเป็นค่ามาตรฐาน',
                staffName: staffName
            });
        } catch (logErr) {
            console.error('AuditLog error:', logErr.message);
        }

        if (io) {
            io.emit('menu_permissions_updated', DEFAULT_SYSTEM_MENU_PERMISSIONS);
        }

        res.json({
            success: true,
            message: 'รีเซ็ตสิทธิ์เมนูเป็นค่าเริ่มต้นเรียบร้อยแล้ว',
            data: DEFAULT_SYSTEM_MENU_PERMISSIONS
        });
    } catch (err) {
        console.error('POST /api/system/menu-permissions/reset error:', err);
        res.status(500).json({ success: false, message: err.message });
    }
});

// Serve frontend SPA (Fallback)
app.get('*', (req, res) => {
    res.sendFile(path.join(__dirname, 'index.html'));
});

// Server Startup Section (Usually at the end)
const startServer = () => {
    const server = http.createServer(app);
    io = new Server(server, { cors: { origin: '*' }, pingTimeout: 60000, pingInterval: 25000 });
    server.listen(PORT, async () => {
        console.log(`Server running on http://localhost:${PORT}`);
        try {
            // Fix any historical 'ชำระปิดยอด/จ่ายเต็ม' transactions where fullRevenue was incorrectly set to package totals
            const res = await FinanceTransaction.updateMany(
                { actionType: 'ชำระปิดยอด/จ่ายเต็ม' },
                [{ $set: { fullRevenue: '$netTotal' } }]
            );
            // Seed default Product Catalog if empty
            await seedDefaultProductCatalog();

            // Sync any legacy finance transactions with missing/mismatched financeProvider
            try {
                const financeWarranties = await Warranty.find({
                    'payment.method': 'finance',
                    'financeDetails.provider': { $exists: true, $ne: '' }
                }).select('policyNumber financeDetails customer shopName').lean();

                for (const fw of financeWarranties) {
                    const provider = fw.financeDetails?.provider;
                    if (!provider) continue;
                    await FinanceTransaction.updateMany(
                        {
                            policyNumber: fw.policyNumber,
                            actionType: { $nin: ['ชำระค่าซ่อมส่วนต่าง', 'คืนเงินชดเชยสละสิทธิ์เครื่อง'] },
                            $or: [
                                { financeProvider: { $exists: false } },
                                { financeProvider: null },
                                { financeProvider: '' },
                                { financeProvider: { $ne: provider } }
                            ]
                        },
                        {
                            $set: {
                                financeProvider: provider,
                                customerName: `${fw.customer?.firstName || ''} ${fw.customer?.lastName || ''}`.trim() || '-',
                                branch: fw.shopName || null
                            }
                        }
                    );
                }
            } catch (legacySyncErr) {
                console.error('⚠️ [Finance Sync] Startup legacy sync error:', legacySyncErr.message);
            }

            // Load and init LINE notification setting
            const lineSetting = await SystemSetting.findOne({ key: 'line_notifications_enabled' });
            if (lineSetting !== null && lineSetting !== undefined && lineSetting.value !== undefined) {
                setLineNotificationsEnabled(!!lineSetting.value);
            } else {
                setLineNotificationsEnabled(true);
                await SystemSetting.findOneAndUpdate(
                    { key: 'line_notifications_enabled' },
                    { key: 'line_notifications_enabled', value: true, updatedAt: new Date() },
                    { upsert: true }
                );
            }
        } catch (err) {
            console.error('Failed to run startup migration/seeding:', err);
        }
    });
};

startServer();
